/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.web.publicapi;

import com.wxcount.common.json.JacksonHelper;
import com.wxcount.framework.web.RequestSizeLimitFilter;
import jakarta.servlet.http.HttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

class RequestSizeLimitFilterPublicApiTest {

  @Test
  void publicLimitConstructorIsCallableFromAnotherPackage() throws Exception {
    RequestSizeLimitFilter filter = new RequestSizeLimitFilter(JacksonHelper.DEFAULT.mapper, 8L);
    MockHttpServletRequest request = request("123456789", 9L);
    MockHttpServletResponse response = new MockHttpServletResponse();
    AtomicInteger downstreamCalls = new AtomicInteger();

    filter.doFilter(request, response, (req, res) -> downstreamCalls.incrementAndGet());

    assertThat(downstreamCalls).hasValue(0);
    assertThat(response.getStatus()).isEqualTo(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
  }

  @Test
  void publicDefaultConstructorUses64MiB() throws Exception {
    RequestSizeLimitFilter filter = new RequestSizeLimitFilter(JacksonHelper.DEFAULT.mapper);
    MockHttpServletRequest request =
        new MockHttpServletRequest("POST", "/api/test") {
          @Override
          public long getContentLengthLong() {
            return 64L * 1024 * 1024 + 1;
          }
        };
    MockHttpServletResponse response = new MockHttpServletResponse();
    AtomicInteger downstreamCalls = new AtomicInteger();

    filter.doFilter(request, response, (req, res) -> downstreamCalls.incrementAndGet());

    assertThat(downstreamCalls).hasValue(0);
    assertThat(response.getStatus()).isEqualTo(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
  }

  private static MockHttpServletRequest request(String body, Long contentLength) {
    MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/test");
    request.setContent(body.getBytes(StandardCharsets.UTF_8));
    if (contentLength != null) {
      request.addHeader("Content-Length", contentLength.toString());
    }
    return request;
  }
}
