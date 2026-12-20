/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.web;

import com.wxcount.common.error.ErrorResponse;
import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.BusinessException;
import com.wxcount.common.exception.SystemException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Slf4j
public class RequestSizeLimitFilter extends OncePerRequestFilter {

  public static final long MAX_BODY_BYTES = 64L * 1024 * 1024;

  private final ObjectMapper objectMapper;
  private final long maxBodyBytes;

  public RequestSizeLimitFilter(ObjectMapper objectMapper) {
    this(objectMapper, MAX_BODY_BYTES);
  }

  public RequestSizeLimitFilter(ObjectMapper objectMapper, long maxBodyBytes) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    if (maxBodyBytes < 0) {
      throw new BusinessException(
          SystemErrorCode.INVALID_ARGUMENT, "Invalid request limit configuration");
    }
    this.maxBodyBytes = maxBodyBytes;
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    long declared = request.getContentLengthLong();
    if (declared > maxBodyBytes) {
      writeJsonResponse(
          response,
          HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE,
          SystemErrorCode.INVALID_ARGUMENT.code(),
          SystemErrorCode.INVALID_ARGUMENT.messageKey(),
          "Request body exceeds the " + maxBodyBytes + "-byte limit");
      return;
    }
    if (declared < 0
        && (request.getHeader("Transfer-Encoding") != null
            || !request.getProtocol().startsWith("HTTP/1."))) {
      log.warn("Chunked request body rejected: uri={}", request.getRequestURI());
      writeJsonResponse(
          response,
          HttpServletResponse.SC_LENGTH_REQUIRED,
          SystemErrorCode.INVALID_ARGUMENT.code(),
          SystemErrorCode.INVALID_ARGUMENT.messageKey(),
          "Content-Length header is required; chunked request bodies are not supported");
      return;
    }
    filterChain.doFilter(request, response);
  }

  long maxBodyBytes() {
    return maxBodyBytes;
  }

  private void writeJsonResponse(
      HttpServletResponse response, int status, String code, String messageKey, String message)
      throws IOException {
    if (response.isCommitted()) {
      closeResponse(response);
      return;
    }
    response.resetBuffer();
    response.setStatus(status);
    response.setContentType("application/json;charset=UTF-8");
    response.setCharacterEncoding("UTF-8");
    ErrorResponse body = new ErrorResponse(code, message, messageKey, null);
    String json = serialize(body);
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    response.setContentLengthLong(bytes.length);
    try {
      response.getOutputStream().write(bytes);
    } catch (IllegalStateException outputStreamUnavailable) {
      response.getWriter().write(json);
    }
  }

  private void closeResponse(HttpServletResponse response) {
    try {
      response.getOutputStream().close();
    } catch (IllegalStateException outputStreamUnavailable) {
      try {
        response.getWriter().close();
      } catch (IOException | RuntimeException closeFailure) {
        log.warn("Failed to close oversized request response", closeFailure);
      }
    } catch (IOException closeFailure) {
      log.warn("Failed to close oversized request response", closeFailure);
    }
  }

  private String serialize(ErrorResponse body) {
    try {
      return objectMapper.writeValueAsString(body);
    } catch (JacksonException ex) {
      throw new SystemException(SystemErrorCode.JSON_SERIALIZE_ERROR, ex);
    }
  }
}
