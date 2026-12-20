/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.web;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.BusinessException;
import com.wxcount.common.exception.SystemException;
import com.wxcount.common.json.JacksonHelper;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("RequestSizeLimitFilter")
class RequestSizeLimitFilterTest {

  private static final long LIMIT = 8L;

  private final RequestSizeLimitFilter filter =
      new RequestSizeLimitFilter(JacksonHelper.DEFAULT.mapper, LIMIT);

  @Test
  @DisplayName(
      "rejects a declared Content-Length above the limit before invoking the downstream chain")
  void declaredLengthOverLimitRejectsBeforeDownstream() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    MockHttpServletResponse response = new MockHttpServletResponse();
    AtomicInteger downstreamCalls = new AtomicInteger();

    filter.doFilter(request, response, (req, res) -> downstreamCalls.incrementAndGet());

    assertThat(downstreamCalls).hasValue(0);
    assertTooLargeResponse(response);
  }

  @Test
  @DisplayName("passes a declared Content-Length exactly at the limit with the body intact")
  void declaredLengthAtLimitPassesWithBodyIntact() throws Exception {
    MockHttpServletRequest request = request("12345678", 8L);
    MockHttpServletResponse response = new MockHttpServletResponse();
    AtomicInteger downstreamCalls = new AtomicInteger();
    AtomicReference<byte[]> downstreamBody = new AtomicReference<>();

    filter.doFilter(
        request,
        response,
        (req, res) -> {
          downstreamCalls.incrementAndGet();
          downstreamBody.set(req.getInputStream().readAllBytes());
          ((HttpServletResponse) res).setStatus(MockHttpServletResponse.SC_OK);
        });

    assertThat(response.getStatus()).isEqualTo(MockHttpServletResponse.SC_OK);
    assertThat(downstreamBody.get()).isEqualTo("12345678".getBytes(StandardCharsets.UTF_8));
    assertThat(downstreamCalls).hasValue(1);
  }

  @Test
  @DisplayName("rejects a chunked request with 411 before invoking the downstream chain")
  void chunkedRequestReturns411BeforeDownstream() throws Exception {
    MockHttpServletRequest request = new MockHttpServletRequest("POST", "/");
    request.addHeader("Transfer-Encoding", "chunked");
    MockHttpServletResponse response = new MockHttpServletResponse();
    Logger logger = (Logger) LoggerFactory.getLogger(RequestSizeLimitFilter.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      filter.doFilter(
          request,
          response,
          (req, res) -> {
            throw new AssertionError("must not be called");
          });

      assertLengthRequiredResponse(response);
      assertThat(appender.list)
          .anySatisfy(
              event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage()).contains("Chunked request body rejected");
              });
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  @DisplayName("rejects an HTTP/2 request without Content-Length with 411 before the downstream")
  void http2RequestWithoutContentLengthReturns411BeforeDownstream() throws Exception {
    MockHttpServletRequest request = new MockHttpServletRequest("POST", "/");
    request.setProtocol("HTTP/2.0");
    MockHttpServletResponse response = new MockHttpServletResponse();
    AtomicInteger downstreamCalls = new AtomicInteger();

    filter.doFilter(request, response, (req, res) -> downstreamCalls.incrementAndGet());

    assertThat(downstreamCalls).hasValue(0);
    assertLengthRequiredResponse(response);
  }

  @Test
  @DisplayName("passes the original request downstream when neither header is present")
  void requestWithoutContentLengthOrTransferEncodingPassesOriginalRequest() throws Exception {
    MockHttpServletRequest request = new MockHttpServletRequest("GET", "/");
    MockHttpServletResponse response = new MockHttpServletResponse();

    filter.doFilter(request, response, (req, res) -> assertThat(req).isSameAs(request));

    assertThat(response.getStatus()).isEqualTo(MockHttpServletResponse.SC_OK);
  }

  @Test
  @DisplayName("rejects a negative configured limit")
  void negativeLimitIsRejected() {
    assertThatThrownBy(() -> new RequestSizeLimitFilter(JacksonHelper.DEFAULT.mapper, -1L))
        .isInstanceOf(BusinessException.class)
        .hasMessage("Invalid request limit configuration");
  }

  @Test
  @DisplayName("propagates downstream failures unrelated to the request size limit")
  void unrelatedDownstreamFailureIsPropagated() {
    BusinessException failure =
        new BusinessException(SystemErrorCode.INVALID_ARGUMENT, "downstream failure");
    MockHttpServletRequest request = request("12345678", 8L);

    assertThatThrownBy(
            () ->
                filter.doFilter(
                    request,
                    new MockHttpServletResponse(),
                    (req, res) -> {
                      throw failure;
                    }))
        .isSameAs(failure);
  }

  @Test
  @DisplayName("fails explicitly when the standard error response cannot be serialized")
  void serializationFailureIsNotHidden() {
    ObjectMapper mapper = mock(ObjectMapper.class);
    JacksonException failure = mock(JacksonException.class);
    when(mapper.writeValueAsString(any())).thenThrow(failure);
    RequestSizeLimitFilter failingFilter = new RequestSizeLimitFilter(mapper, LIMIT);

    assertThatThrownBy(
            () ->
                failingFilter.doFilter(
                    request("123456789", 9L),
                    new MockHttpServletResponse(),
                    (req, res) -> {
                      throw new AssertionError("must not be called");
                    }))
        .isInstanceOf(SystemException.class)
        .hasCause(failure);
  }

  @Test
  @DisplayName("uses 64 MiB as the production default limit")
  void productionDefaultIs64MiB() {
    RequestSizeLimitFilter defaultFilter = new RequestSizeLimitFilter(JacksonHelper.DEFAULT.mapper);

    assertThat(defaultFilter.maxBodyBytes()).isEqualTo(64L * 1024 * 1024);
  }

  @Test
  @DisplayName("writes JSON 413 through an output stream already opened before the filter")
  void uncommittedOutputStreamResponseGetsJsonError() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    MockHttpServletResponse response = new MockHttpServletResponse();
    response.getOutputStream().write('x');

    filter.doFilter(
        request,
        response,
        (req, res) -> {
          throw new AssertionError("must not be called");
        });

    assertTooLargeResponse(response);
  }

  @Test
  @DisplayName("writes JSON 413 through a writer already opened before the filter")
  void uncommittedWriterResponseGetsJsonError() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    MockHttpServletResponse response = new MockHttpServletResponse();
    response.getWriter().write("partial");

    filter.doFilter(
        request,
        response,
        (req, res) -> {
          throw new AssertionError("must not be called");
        });

    assertTooLargeResponse(response);
  }

  @Test
  @DisplayName("closes an already committed response instead of overwriting the partial response")
  void committedResponseIsClosedWithoutOverwritingIt() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    TrackingResponse response = new TrackingResponse();
    response.setStatus(MockHttpServletResponse.SC_OK);
    response.getOutputStream().write("partial".getBytes(StandardCharsets.UTF_8));
    response.flushBuffer();
    response.setCommitted(true);

    filter.doFilter(
        request,
        response,
        (req, res) -> {
          throw new AssertionError("must not be called");
        });

    assertThat(response.isCommitted()).isTrue();
    assertThat(response.closeCalls()).isEqualTo(1);
    assertThat(response.getStatus()).isEqualTo(MockHttpServletResponse.SC_OK);
    assertThat(response.getContentAsString()).isEqualTo("partial");
  }

  @Test
  @DisplayName("closes an already committed response when Content-Length alone exceeds the limit")
  void committedResponseIsClosedForDeclaredLengthOverLimit() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    TrackingResponse response = new TrackingResponse();
    response.setStatus(MockHttpServletResponse.SC_OK);
    response.flushBuffer();
    response.setCommitted(true);

    filter.doFilter(
        request,
        response,
        (req, res) -> {
          throw new AssertionError("must not be called");
        });

    assertThat(response.closeCalls()).isEqualTo(1);
    assertThat(response.getContentAsString()).isEmpty();
  }

  @Test
  @DisplayName(
      "closes a committed response through its writer when the output stream is unavailable")
  void committedWriterResponseIsClosed() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    MockHttpServletResponse response = new MockHttpServletResponse();
    response.getWriter().write("partial");
    response.setCommitted(true);

    filter.doFilter(
        request,
        response,
        (req, res) -> {
          throw new AssertionError("must not be called");
        });

    assertThat(response.getContentAsString()).isEqualTo("partial");
  }

  @Test
  @DisplayName("does not mask the original failure when closing a committed response fails")
  void committedResponseCloseFailureIsLogged() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    HttpServletResponse response = mock(HttpServletResponse.class);
    ServletOutputStream outputStream = mock(ServletOutputStream.class);
    when(response.isCommitted()).thenReturn(true);
    when(response.getOutputStream()).thenReturn(outputStream);
    doThrow(new IOException("close failed")).when(outputStream).close();

    filter.doFilter(
        request,
        response,
        (req, res) -> {
          throw new AssertionError("must not be called");
        });

    verify(outputStream).close();
  }

  @Test
  @DisplayName("logs WARN when a writer-backed committed response fails to close")
  void committedWriterCloseFailureLogsWarning() throws Exception {
    MockHttpServletRequest request = request("123456789", 9L);
    HttpServletResponse response = mock(HttpServletResponse.class);
    PrintWriter writer = mock(PrintWriter.class);
    when(response.isCommitted()).thenReturn(true);
    when(response.getOutputStream()).thenThrow(new IllegalStateException("writer in use"));
    when(response.getWriter()).thenReturn(writer);
    doThrow(new IOException("writer close failed")).when(writer).close();
    Logger logger = (Logger) LoggerFactory.getLogger(RequestSizeLimitFilter.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      filter.doFilter(
          request,
          response,
          (req, res) -> {
            throw new AssertionError("must not be called");
          });

      verify(writer).close();
      assertThat(appender.list)
          .anySatisfy(
              event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage())
                    .contains("Failed to close oversized request response");
              });
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  private static MockHttpServletRequest request(String body, Long contentLength) {
    MockHttpServletRequest request =
        new MockHttpServletRequest("POST", "/api/test") {
          @Override
          public long getContentLengthLong() {
            return contentLength != null ? contentLength : super.getContentLengthLong();
          }
        };
    request.setContent(body.getBytes(StandardCharsets.UTF_8));
    return request;
  }

  private static void assertTooLargeResponse(MockHttpServletResponse response) throws IOException {
    assertThat(response.getStatus()).isEqualTo(MockHttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
    assertThat(response.getContentType()).startsWith("application/json");
    JsonNode body = JacksonHelper.readTree(response.getContentAsString());
    assertThat(body.path("code").asString()).isEqualTo("SYS-3007");
    assertThat(body.path("message").asString()).isEqualTo("Request body exceeds the 8-byte limit");
    assertThat(body.path("messageKey").asString()).isEqualTo("sys.invalid_argument");
  }

  private static void assertLengthRequiredResponse(MockHttpServletResponse response)
      throws IOException {
    assertThat(response.getStatus()).isEqualTo(HttpServletResponse.SC_LENGTH_REQUIRED);
    assertThat(response.getContentType()).startsWith("application/json");
    JsonNode body = JacksonHelper.readTree(response.getContentAsString());
    assertThat(body.path("code").asString()).isEqualTo("SYS-3007");
    assertThat(body.path("messageKey").asString()).isEqualTo("sys.invalid_argument");
    assertThat(body.path("message").asString())
        .isEqualTo("Content-Length header is required; chunked request bodies are not supported");
  }

  private static final class TrackingResponse extends MockHttpServletResponse {

    private final AtomicInteger closeCalls = new AtomicInteger();
    private TrackingServletOutputStream outputStream;

    @Override
    public ServletOutputStream getOutputStream() {
      if (outputStream == null) {
        outputStream = new TrackingServletOutputStream(super.getOutputStream(), closeCalls);
      }
      return outputStream;
    }

    int closeCalls() {
      return closeCalls.get();
    }
  }

  private static final class TrackingServletOutputStream extends ServletOutputStream {

    private final ServletOutputStream delegate;
    private final AtomicInteger closeCalls;

    private TrackingServletOutputStream(ServletOutputStream delegate, AtomicInteger closeCalls) {
      this.delegate = delegate;
      this.closeCalls = closeCalls;
    }

    @Override
    public void write(int value) throws IOException {
      delegate.write(value);
    }

    @Override
    public void write(byte[] bytes, int offset, int length) throws IOException {
      delegate.write(bytes, offset, length);
    }

    @Override
    public void flush() throws IOException {
      delegate.flush();
    }

    @Override
    public void close() throws IOException {
      closeCalls.incrementAndGet();
      delegate.close();
    }

    @Override
    public boolean isReady() {
      return true;
    }

    @Override
    public void setWriteListener(WriteListener writeListener) {
      throw new UnsupportedOperationException(
          "Synchronous test stream does not support WriteListener");
    }
  }
}
