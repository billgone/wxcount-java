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
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.WebSocketSession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class JsonRpcClientTest {

  @Test
  void notificationNeverReachesDispatcherNorThrows() throws Exception {

    JsonRpcDispatcher dispatcher = mock(JsonRpcDispatcher.class);
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    WebSocketSession session = mock(WebSocketSession.class);

    assertThatCode(
            () ->
                client.handleIncoming(
                    session, "{\"jsonrpc\":\"2.0\",\"method\":\"_pong\",\"params\":{\"t\":1}}"))
        .doesNotThrowAnyException();
    assertThatCode(
            () ->
                client.handleIncoming(
                    session, "{\"jsonrpc\":\"2.0\",\"method\":\"unknown.notify\"}"))
        .doesNotThrowAnyException();

    verify(dispatcher, never()).dispatch(any());
    verify(dispatcher, never()).dispatchAsync(any());
    verify(session, never()).sendMessage(any());
  }

  @Test
  void ackNotifyRoutesStringAckId() throws Exception {
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    List<String> acks = new CopyOnWriteArrayList<>();
    client.onAck(acks::add);
    WebSocketSession session = mock(WebSocketSession.class);

    client.handleIncoming(
        session, "{\"jsonrpc\":\"2.0\",\"method\":\"_ack\",\"params\":{\"ackId\":\"op-Xg5z\"}}");

    assertThat(acks).containsExactly("op-Xg5z");
    verify(session, never()).sendMessage(any());
  }

  @Test
  void numericAckIdIsAcceptedAsString() throws Exception {
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    List<String> acks = new CopyOnWriteArrayList<>();
    client.onAck(acks::add);
    WebSocketSession session = mock(WebSocketSession.class);

    client.handleIncoming(
        session, "{\"jsonrpc\":\"2.0\",\"method\":\"_ack\",\"params\":{\"ackId\":42}}");

    assertThat(acks).containsExactly("42");
  }

  @Test
  void nonScalarAckIdIsIgnoredWithoutThrowing() throws Exception {
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    List<String> acks = new CopyOnWriteArrayList<>();
    client.onAck(acks::add);
    WebSocketSession session = mock(WebSocketSession.class);

    assertThatCode(
            () ->
                client.handleIncoming(
                    session,
                    "{\"jsonrpc\":\"2.0\",\"method\":\"_ack\",\"params\":{\"ackId\":true}}"))
        .doesNotThrowAnyException();
    assertThat(acks).isEmpty();
  }

  @Test
  void notifyWhenNotConnectedIsDroppedWithoutThrowing() {
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);

    assertThatCode(() -> client.notify("agent.register", null)).doesNotThrowAnyException();
  }

  @Test
  void responseShapedMessageWithoutPendingIsDroppedWithoutReachingDispatcher() throws Exception {

    JsonRpcDispatcher dispatcher = mock(JsonRpcDispatcher.class);
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    WebSocketSession session = mock(WebSocketSession.class);

    assertThatCode(
            () -> client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"result\":\"x\",\"id\":1}"))
        .doesNotThrowAnyException();

    verify(dispatcher, never()).dispatch(any());
    verify(dispatcher, never()).dispatchAsync(any());
    verify(session, never()).sendMessage(any());
  }

  @Test
  void malformedInboundMessageIsWarnedNotThrown() throws Exception {
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    WebSocketSession session = mock(WebSocketSession.class);

    String longGarbage = "not-json-".repeat(50);
    assertThatCode(() -> client.handleIncoming(session, longGarbage)).doesNotThrowAnyException();
    verify(session, never()).sendMessage(any());
  }

  @Test
  void structurallyInvalidFramesAreWarnedNotThrown() throws Exception {
    JsonRpcDispatcher dispatcher = mock(JsonRpcDispatcher.class);
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    WebSocketSession session = mock(WebSocketSession.class);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      String noMethod = "{\"jsonrpc\":\"2.0\",\"id\":1}";
      String wrongVersion = "{\"jsonrpc\":\"1.0\",\"method\":\"x.y\",\"id\":1}";
      assertThatCode(() -> client.handleIncoming(session, noMethod)).doesNotThrowAnyException();
      assertThatCode(() -> client.handleIncoming(session, wrongVersion)).doesNotThrowAnyException();

      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .containsExactly(
              "[ijsonrpc-client] inbound message failed, length="
                  + noMethod.length()
                  + ", err=JsonRpcException:protocol-error",
              "[ijsonrpc-client] inbound message failed, length="
                  + wrongVersion.length()
                  + ", err=JsonRpcException:protocol-error");
      verify(dispatcher, never()).dispatch(any());
      verify(dispatcher, never()).dispatchAsync(any());
      verify(session, never()).sendMessage(any());
    } finally {
      logger.detachAppender(logs);
    }
  }

  @Test
  void responseSendFailureIsWarnedNotThrown() throws Exception {
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    AtomicInteger handlerCalls = new AtomicInteger();
    dispatcher.register(
        "slot.exec",
        req -> {
          handlerCalls.incrementAndGet();
          return "done";
        });
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    WebSocketSession session = mock(WebSocketSession.class);
    doThrow(new IOException("connection closed")).when(session).sendMessage(any());

    assertThatCode(
            () ->
                client.handleIncoming(
                    session, "{\"jsonrpc\":\"2.0\",\"method\":\"slot.exec\",\"id\":3}"))
        .doesNotThrowAnyException();
    assertThat(handlerCalls.get()).isOne();
  }

  @Test
  void ackWithoutListenerIsIgnored() {
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    WebSocketSession session = mock(WebSocketSession.class);

    assertThatCode(
            () ->
                client.handleIncoming(
                    session, "{\"jsonrpc\":\"2.0\",\"method\":\"_ack\",\"params\":{\"ackId\":7}}"))
        .doesNotThrowAnyException();
  }

  @Test
  void publicConstructorAppliesMessageLimitAndShutsDownCleanly() {

    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(1, 1),
            new PingPolicy(10_000, 10_000),
            4096);

    assertThat(client.maxMessageBytes()).isEqualTo(4096);
    client.shutdown();
  }

  @Test
  void ackNotifyWithoutMapParamsIsIgnoredWithoutThrowing() throws Exception {
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    JsonRpcClient client = new JsonRpcClient(JacksonHelper.DEFAULT, dispatcher, Runnable::run);
    List<String> acks = new CopyOnWriteArrayList<>();
    client.onAck(acks::add);
    WebSocketSession session = mock(WebSocketSession.class);

    assertThatCode(
            () -> client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"method\":\"_ack\"}"))
        .doesNotThrowAnyException();
    assertThat(acks).isEmpty();
  }
}
