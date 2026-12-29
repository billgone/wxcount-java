/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.LinkedHashMap;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record JsonRpcError(int code, String message, Object data) {

  public static final int PARSE_ERROR = -32_700;

  public static final int INVALID_REQUEST = -32_600;

  public static final int METHOD_NOT_FOUND = -32_601;

  public static final int INTERNAL_ERROR = -32_603;

  public static final int APPLICATION_ERROR = -32_000;

  public static JsonRpcError applicationError(String message, Object data) {
    return new JsonRpcError(APPLICATION_ERROR, message, data);
  }

  public static final int RESPONSE_TOO_LARGE = -32_001;

  public static final int REQUEST_TOO_LARGE = -32_002;

  public static JsonRpcError requestTooLarge(long bytes, long limit) {
    return new JsonRpcError(
        REQUEST_TOO_LARGE,
        "request message too large: bytes=" + bytes + ", limit=" + limit,
        oversizedData(bytes, limit));
  }

  public static JsonRpcError responseTooLarge(long bytes, long limit) {
    return new JsonRpcError(
        RESPONSE_TOO_LARGE,
        "response message too large: bytes=" + bytes + ", limit=" + limit,
        oversizedData(bytes, limit));
  }

  @SuppressWarnings("PMD.UseConcurrentHashMap")
  private static Map<String, Long> oversizedData(long bytes, long limit) {
    Map<String, Long> data = new LinkedHashMap<>();
    data.put("bytes", bytes);
    data.put("limit", limit);
    return data;
  }

  public static JsonRpcError methodNotFound(String method) {
    return new JsonRpcError(METHOD_NOT_FOUND, "method not found: " + method, null);
  }

  public static JsonRpcError internalError(String message) {
    return new JsonRpcError(
        INTERNAL_ERROR, message != null ? message : "internal error (no message)", null);
  }
}
