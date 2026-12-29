/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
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
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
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

  @Test
  void nonObjectJsonFramesAreWarnedWithoutThrowing() throws Exception {
    List<Runnable> queued = new ArrayList<>();
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    WebSocketSession session = mock(WebSocketSession.class);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      assertThatCode(() -> handler.handleTextMessage(session, new TextMessage("[]")))
          .doesNotThrowAnyException();
      assertThatCode(() -> handler.handleTextMessage(session, new TextMessage("null")))
          .doesNotThrowAnyException();
      assertThat(queued).hasSize(2);

      queued.forEach(Runnable::run);

      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .containsExactly(
              "[ijsonrpc-client] inbound message failed, length=2, err=JsonRpcException:protocol-error",
              "[ijsonrpc-client] inbound message failed, length=4, err=NullPointerException:processing-error");
      verify(session, never()).sendMessage(any());
    } finally {
      logger.detachAppender(logs);
    }
  }

  @Test
  void requestCarryingResultMemberIsSubmittedToExecutorNotHandledAsResponse() throws Exception {
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    dispatcher.register("slot.exec", req -> "done");
    List<Runnable> queued = new ArrayList<>();
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    WebSocketSession session = mock(WebSocketSession.class);

    handler.handleTextMessage(
        session,
        new TextMessage(
            "{\"jsonrpc\":\"2.0\",\"method\":\"slot.exec\",\"id\":7,\"result\":\"x\"}"));

    assertThat(queued).as("frame with method is a request, not an inline response").hasSize(1);
    verify(session, never()).sendMessage(any());

    queued.get(0).run();

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    assertThat(sent.getValue().getPayload()).contains("\"result\":\"done\"").contains("\"id\":7");
  }

  @Test
  void malformedFrameIsWarnedOnTheReadingThreadWithoutReachingExecutor() {
    List<Runnable> queued = new ArrayList<>();
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      String bad = "not-json-" + "x".repeat(100);
      assertThatCode(
              () -> handler.handleTextMessage(mock(WebSocketSession.class), new TextMessage(bad)))
          .doesNotThrowAnyException();

      assertThat(queued).isEmpty();
      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .contains(
              "[ijsonrpc-client] inbound message failed, length=109, err=JsonRpcException:protocol-error");
    } finally {
      logger.detachAppender(logs);
    }
  }

  @Test
  void oversizedMalformedFrameIsWarnedOnTheReadingThreadWithoutReachingExecutor() throws Exception {
    WebSocketSession session = mock(WebSocketSession.class);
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
    List<Runnable> queued = new ArrayList<>();
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queued::add);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      String oversizedGarbage = "garbage".repeat(120);
      assertThat(JsonRpcMessageLimits.utf8Length(oversizedGarbage)).isGreaterThan(512);
      assertThatCode(() -> handler.handleTextMessage(session, new TextMessage(oversizedGarbage)))
          .doesNotThrowAnyException();

      assertThat(queued).isEmpty();
      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .contains(
              "[ijsonrpc-client] oversized inbound frame dropped (unparseable), bytes=840, limit=512, err=JsonRpcException:protocol-error");
      verify(session, never()).sendMessage(any());
    } finally {
      logger.detachAppender(logs);
      client.shutdown();
    }
  }
}
