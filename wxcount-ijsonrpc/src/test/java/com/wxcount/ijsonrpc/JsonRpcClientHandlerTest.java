/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.json.JacksonHelper;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JsonRpcClientHandlerTest {

  @Test
  void reverseCallRunsOnExecutorAndWritesResponse() throws Exception {
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    AtomicBoolean handlerRan = new AtomicBoolean();
    dispatcher.register(
        "slot.exec",
        req -> {
          handlerRan.set(true);
          return "done:" + req.method();
        });

    List<Runnable> queued = new ArrayList<>();
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    WebSocketSession session = mock(WebSocketSession.class);

    handler.handleTextMessage(
        session, new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"slot.exec\",\"id\":7}"));

    assertThat(queued).hasSize(1);
    assertThat(handlerRan).isFalse();
    verify(session, never()).sendMessage(any());

    queued.get(0).run();

    assertThat(handlerRan).isTrue();
    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    assertThat(sent.getValue().getPayload())
        .contains("\"result\":\"done:slot.exec\"")
        .contains("\"id\":7");
  }

  @Test
  void responseFrameIsHandledInlineWithoutQueueingIntoExecutor() throws Exception {
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    when(session.getId()).thenReturn("session-1");
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(60_000, 60_000),
            new PingPolicy(60_000, 60_000),
            512,
            wsClient,
            10_000);
    client.connect(URI.create("ws://localhost:9090/rpc"), "Bearer t");
    wsClient.awaitExecute(1);
    List<Runnable> queued = new ArrayList<>();
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));

      handler.handleTextMessage(
          session, new TextMessage("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ok\"}"));

      assertThat(queued).isEmpty();
      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("ok");
    } finally {
      client.shutdown();
    }
  }

  @Test
  void requestFrameIsStillSubmittedToExecutor() {
    List<Runnable> queued = new ArrayList<>();
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    WebSocketSession session = mock(WebSocketSession.class);
    try {
      handler.handleTextMessage(
          session, new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"x.y\",\"id\":1}"));

      assertThat(queued).hasSize(1);
    } finally {
      client.shutdown();
    }
  }

  @Test
  void controlFrameIsHandledInlineWithoutQueueingIntoExecutor() throws Exception {

    List<Runnable> queued = new ArrayList<>();
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    WebSocketSession session = mock(WebSocketSession.class);

    handler.handleTextMessage(
        session, new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"_pong\"}"));
    handler.handleTextMessage(
        session,
        new TextMessage(
            "{\"jsonrpc\":\"2.0\",\"method\":\"_ack\",\"params\":{\"ackId\":\"op-1\"}}"));

    assertThat(queued).as("control frames bypass the business executor").isEmpty();
    verify(session, never()).sendMessage(any());
  }
}
