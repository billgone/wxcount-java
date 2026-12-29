/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.json.Jackson;
import com.wxcount.common.misc.StringHelper;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.JsonNode;

public class JsonRpcCodec {

  private final Jackson jackson;

  public JsonRpcCodec(Jackson jackson) {
    this.jackson = jackson;
  }

  public String encodeRequest(JsonRpcRequest req) {
    return jackson.str(req);
  }

  public JsonRpcRequest decodeRequest(String json) {
    return decodeRequest(readTree(json, "request"));
  }

  JsonRpcRequest decodeRequest(JsonNode node) {
    JsonRpcRequest req;
    try {
      req = jackson.objectMapper().treeToValue(node, JsonRpcRequest.class);
    } catch (JacksonException e) {
      throw new JsonRpcException(
          new JsonRpcError(JsonRpcError.PARSE_ERROR, "parse error: " + e.getMessage(), null));
    }
    if (req.method() == null) {
      throw invalidRequest("request missing method member");
    }
    if (req.jsonrpc() != null && !JsonRpcRequest.V2_0.equals(req.jsonrpc())) {
      throw invalidRequest("unsupported jsonrpc version: " + req.jsonrpc());
    }
    return req;
  }

  public String encodeResponse(JsonRpcResponse resp) {
    return jackson.str(resp);
  }

  public JsonRpcResponse decodeResponse(String json) {
    return decodeResponse(readTree(json, "response"));
  }

  JsonRpcResponse decodeResponse(JsonNode node) {
    if (node.has("result") && node.has("error")) {
      throw invalidRequest("response has both result and error members");
    }
    JsonNode version = node.get("jsonrpc");
    if (version != null && !JsonRpcRequest.V2_0.equals(version.asString())) {
      throw invalidRequest("unsupported jsonrpc version: " + version.asString());
    }
    try {
      return jackson.objectMapper().treeToValue(node, JsonRpcResponse.class);
    } catch (JacksonException e) {
      throw new JsonRpcException(
          new JsonRpcError(JsonRpcError.PARSE_ERROR, "parse error: " + e.getMessage(), null));
    }
  }

  public boolean isResponse(String json) {
    return isResponse(readTree(json));
  }

  boolean isResponse(JsonNode frame) {
    return responseShaped(frame.has("method"), frame.has("result"), frame.has("error"));
  }

  private static boolean responseShaped(boolean hasMethod, boolean hasResult, boolean hasError) {
    return !hasMethod && (hasResult || hasError);
  }

  JsonNode readTree(String json) {
    return readTree(json, "message");
  }

  record OversizedHeader(String method, Long id, boolean response) {

    boolean isGarbage() {
      return !response && method == null;
    }
  }

  OversizedHeader parseOversizedHeader(String json) {
    if (StringHelper.isBlank(json)) {
      throw new JsonRpcException(new JsonRpcError(JsonRpcError.PARSE_ERROR, "empty message", null));
    }
    try (JsonParser parser = jackson.objectMapper().createParser(json)) {
      if (parser.nextToken() != JsonToken.START_OBJECT) {
        throw invalidRequest("message must be a JSON object");
      }
      boolean hasMethod = false;
      boolean hasVersion = false;
      boolean hasResult = false;
      boolean hasError = false;
      String method = null;
      Long id = null;
      String version = null;
      while (parser.nextToken() == JsonToken.PROPERTY_NAME) {
        String name = parser.currentName();
        JsonToken valueToken = parser.nextToken();
        switch (name) {
          case "method" -> {
            hasMethod = true;
            if (!valueToken.isScalarValue()) {
              throw invalidRequest("method must be a scalar");
            }
            method = parser.getValueAsString();
            if (method == null) {
              throw invalidRequest("method must not be null");
            }
          }
          case "id" -> {
            if (valueToken != JsonToken.VALUE_NULL) {
              if (!valueToken.isScalarValue()) {
                throw invalidRequest("id must be a scalar");
              }
              id = parser.getLongValue();
            }
          }
          case "jsonrpc" -> {
            hasVersion = true;
            if (!valueToken.isScalarValue()) {
              throw invalidRequest("jsonrpc must be a scalar");
            }
            version = parser.getValueAsString();
          }
          case "result" -> {
            hasResult = true;
          }
          case "error" -> {
            hasError = true;
          }
          default -> {

          }
        }
        parser.skipChildren();
      }
      if (parser.currentToken() != JsonToken.END_OBJECT || parser.nextToken() != null) {
        throw invalidRequest("trailing content after message");
      }
      if (hasResult && hasError) {
        throw invalidRequest("response has both result and error members");
      }
      if (hasVersion && !JsonRpcRequest.V2_0.equals(version)) {
        throw invalidRequest("unsupported jsonrpc version");
      }
      return new OversizedHeader(method, id, responseShaped(hasMethod, hasResult, hasError));
    } catch (JacksonException e) {
      throw new JsonRpcException(new JsonRpcError(JsonRpcError.PARSE_ERROR, "parse error", null));
    }
  }

  private JsonNode readTree(String json, String kind) {
    if (StringHelper.isBlank(json)) {
      throw new JsonRpcException(new JsonRpcError(JsonRpcError.PARSE_ERROR, "empty " + kind, null));
    }
    try {
      return jackson.objectMapper().readTree(json);
    } catch (JacksonException e) {
      throw new JsonRpcException(
          new JsonRpcError(JsonRpcError.PARSE_ERROR, "parse error: " + e.getMessage(), null));
    }
  }

  private static JsonRpcException invalidRequest(String message) {
    return new JsonRpcException(new JsonRpcError(JsonRpcError.INVALID_REQUEST, message, null));
  }
}
