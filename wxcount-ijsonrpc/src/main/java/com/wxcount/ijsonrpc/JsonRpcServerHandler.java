/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import java.util.function.BiConsumer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Slf4j
public class JsonRpcServerHandler extends TextWebSocketHandler {

  public static final String ATTR_CONNECTION_KEY = "ijsonrpc.connectionKey";

  private final JsonRpcServer server;

  JsonRpcServerHandler(JsonRpcServer server) {
    this.server = server;
  }

  @Override
  public void afterConnectionEstablished(WebSocketSession session) {
    Object key = session.getAttributes().get(ATTR_CONNECTION_KEY);
    if (key instanceof String connectionKey && !connectionKey.isBlank()) {
      server.registerConnection(connectionKey, session);
    } else {

      log.warn(
          "[ijsonrpc-server] connection established without key, sessionId={}", session.getId());
    }
  }

  @Override
  protected void handleTextMessage(WebSocketSession session, TextMessage message) {
    String payload = message.getPayload();

    String method = "?";
    try {
      String key = connectionKey(session);
      if (JsonRpcMessageLimits.exceeds(payload, server.maxMessageBytes())) {
        server.handleOversizedInbound(key, session, payload);
        return;
      }
      if (server.codec().isResponse(payload)) {
        server.handleResponse(key, session, server.codec().decodeResponse(payload));
      } else {
        JsonRpcRequest request = server.codec().decodeRequest(payload);
        method = request.method();
        if (request.isNotification()) {
          routeNotify(key, session, request);
        } else {
          routeCall(key, session, request);
        }
      }
    } catch (Exception e) {

      log.warn(
          "[ijsonrpc-server] inbound message failed, method={}, length={}, err={}",
          brief(method),
          payload.length(),
          summarize(e));
    }
  }

  static String summarize(Exception e) {
    String reason;
    if (e instanceof JsonRpcException) {
      reason = "protocol-error";
    } else if (e instanceof java.io.IOException) {
      reason = "io-error";
    } else if (e instanceof IllegalArgumentException) {
      reason = "invalid-input";
    } else {
      reason = "processing-error";
    }
    return e.getClass().getSimpleName() + ":" + reason;
  }

  static String brief(String method) {
    if (method == null || method.isEmpty()) {
      return method;
    }
    StringBuilder cleaned = new StringBuilder(Math.min(method.length(), 200));
    int offset = 0;
    while (offset < method.length() && cleaned.length() < 200) {
      int codePoint = method.codePointAt(offset);
      offset += Character.charCount(codePoint);
      boolean control =
          codePoint <= 0x1f
              || (codePoint >= 0x7f && codePoint <= 0x9f)
              || codePoint == 0x2028
              || codePoint == 0x2029;
      if (control) {
        cleaned.append("\\u").append(String.format("%04X", codePoint));
      } else {
        cleaned.appendCodePoint(codePoint);
      }
    }
    return cleaned.toString();
  }

  private void routeNotify(String key, WebSocketSession session, JsonRpcRequest request) {
    if ("_ping".equals(request.method())) {
      server.handlePing(key, session);
      return;
    }
    if (!server.ownsConnection(key, session)) {
      if (log.isDebugEnabled()) {
        log.debug(
            "[ijsonrpc-server] notify of superseded/unknown connection dropped, key={}, method={}",
            key,
            brief(request.method()));
      }
      return;
    }
    BiConsumer<String, JsonRpcRequest> listener = server.notifyListener();
    if (listener == null) {
      log.warn(
          "[ijsonrpc-server] notify dropped (no listener registered), key={}, method={}",
          key,
          brief(request.method()));
      return;
    }
    if (log.isDebugEnabled()) {
      log.debug("[ijsonrpc-server] notify routed, key={}, method={}", key, brief(request.method()));
    }
    listener.accept(key, request);
  }

  @SuppressWarnings("PMD.CloseResource")
  private void routeCall(String key, WebSocketSession session, JsonRpcRequest request) {
    JsonRpcConnection conn = server.ownedConnection(key, session);
    if (conn == null) {
      log.warn(
          "[ijsonrpc-server] call from superseded/unknown connection dropped, key={}, method={}",
          key,
          brief(request.method()));
      return;
    }
    server.handleCall(conn, session, request);
  }

  @Override
  public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
    Object key = session.getAttributes().get(ATTR_CONNECTION_KEY);
    if (key instanceof String connectionKey && !connectionKey.isBlank()) {
      server.handleDisconnect(connectionKey, session, status);
    } else {
      if (log.isDebugEnabled()) {
        log.debug(
            "[ijsonrpc-server] closed unregistered connection, sessionId={}", session.getId());
      }
    }
  }

  @Override
  public void handleTransportError(WebSocketSession session, Throwable exception) {
    Object key = session.getAttributes().get(ATTR_CONNECTION_KEY);
    if (key instanceof String connectionKey && !connectionKey.isBlank()) {
      log.warn(
          "[ijsonrpc-server] transport error, key={}, sessionId={}, err={}",
          connectionKey,
          session.getId(),
          exception);
      server.handleDisconnect(connectionKey, session, CloseStatus.SERVER_ERROR);
    } else {
      if (log.isDebugEnabled()) {
        log.debug(
            "[ijsonrpc-server] transport error on unregistered connection, sessionId={}",
            session.getId());
      }
    }
  }

  private String connectionKey(WebSocketSession session) {
    Object key = session.getAttributes().get(ATTR_CONNECTION_KEY);
    if (key instanceof String connectionKey && !connectionKey.isBlank()) {
      return connectionKey;
    }
    throw new JsonRpcException(
        new JsonRpcError(JsonRpcError.INVALID_REQUEST, "no connection key on session", null));
  }
}
