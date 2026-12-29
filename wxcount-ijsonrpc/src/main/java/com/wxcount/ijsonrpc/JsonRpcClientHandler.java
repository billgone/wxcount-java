/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Slf4j
public class JsonRpcClientHandler extends TextWebSocketHandler {

  private final JsonRpcClient client;
  private final Executor executor;

  JsonRpcClientHandler(JsonRpcClient client, Executor executor) {
    this.client = client;
    this.executor = executor;
  }

  @Override
  public void afterConnectionEstablished(WebSocketSession session) throws Exception {
    session.setTextMessageSizeLimit(client.maxMessageBytes());
  }

  @Override
  protected void handleTextMessage(WebSocketSession session, TextMessage message) {
    String payload = message.getPayload();
    if (JsonRpcMessageLimits.exceeds(payload, client.maxMessageBytes())) {
      if (client.isResponseShaped(payload)) {
        client.handleOversizedInbound(session, payload);
      } else {
        submit(() -> client.handleOversizedInbound(session, payload), session);
      }
      return;
    }
    if (isControlFrame(payload)) {
      client.handleIncoming(session, payload);
      return;
    }
    if (client.isResponseShaped(payload)) {
      client.handleIncoming(session, payload);
      return;
    }
    submit(() -> client.handleIncoming(session, payload), session);
  }

  private void submit(Runnable task, WebSocketSession session) {
    try {
      executor.execute(task);
    } catch (RejectedExecutionException e) {
      log.warn(
          "[ijsonrpc-client] inbound task rejected by executor, sessionId={}, length={}",
          session.getId(),
          JsonRpcServerHandler.summarize(e));
    }
  }

  private static boolean isControlFrame(String payload) {
    return payload.contains("\"_pong\"") || payload.contains("\"_ack\"");
  }

  @Override
  public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
    client.handleConnectionClosed(session, status);
  }

  @Override
  public void handleTransportError(WebSocketSession session, Throwable exception) {
    client.handleTransportError(session, exception);
  }
}
