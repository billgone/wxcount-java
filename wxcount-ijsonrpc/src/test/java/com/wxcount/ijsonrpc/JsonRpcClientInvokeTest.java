/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.BadRequestException;
import com.wxcount.common.exception.InternalErrorException;
import com.wxcount.common.json.JacksonHelper;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JsonRpcClientInvokeTest {

  private static final int LIMIT = 512;

  @Test
  void invokeSendsCallWithIdAndCompletesFromMatchingResponse() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("x.y", Map.of("value", 1), Duration.ofSeconds(5));

      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session).sendMessage(sent.capture());
      assertThat(sent.getValue().getPayload())
          .contains("\"method\":\"x.y\"")
          .contains("\"id\":1")
          .contains("\"jsonrpc\":\"2.0\"");

      client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ok\"}");

      JsonRpcResponse response = future.get(1, TimeUnit.SECONDS);
      assertThat(response.result()).isEqualTo("ok");
      assertThat(response.error()).isNull();
    } finally {
      client.shutdown();
    }
  }

  @Test
  void idsIncrementPerInvoke() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      client.invoke("x.y", null, Duration.ofSeconds(5));
      client.invoke("x.y", null, Duration.ofSeconds(5));

      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session, times(2)).sendMessage(sent.capture());
      assertThat(sent.getAllValues().get(0).getPayload()).contains("\"id\":1");
      assertThat(sent.getAllValues().get(1).getPayload()).contains("\"id\":2");
    } finally {
      client.shutdown();
    }
  }

  @Test
  void responseCompletesPendingEvenWhenBusinessExecutorIsBlocked() throws Exception {
    WebSocketSession session = mockSession();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch occupied = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    JsonRpcClient client = connectedClient(session, new JsonRpcDispatcher(), executor);
    try {
      executor.execute(
          () -> {
            occupied.countDown();
            try {
              release.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
      assertThat(occupied.await(1, TimeUnit.SECONDS)).isTrue();
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));

      new JsonRpcClientHandler(client, executor)
          .handleTextMessage(
              session, new TextMessage("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ok\"}"));

      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("ok");
    } finally {
      release.countDown();
      executor.shutdownNow();
      client.shutdown();
    }
  }

  @Test
  void oversizedResponseFailsMatchingPendingOnTheReadingThread() throws Exception {
    WebSocketSession session = mockSession();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch occupied = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    JsonRpcClient client = connectedClient(session, new JsonRpcDispatcher(), executor);
    try {
      executor.execute(
          () -> {
            occupied.countDown();
            try {
              release.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
      assertThat(occupied.await(1, TimeUnit.SECONDS)).isTrue();
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));
      String oversized = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"" + "中".repeat(200) + "\"}";
      assertThat(JsonRpcMessageLimits.utf8Length(oversized)).isGreaterThan(LIMIT);

      new JsonRpcClientHandler(client, executor)
          .handleTextMessage(session, new TextMessage(oversized));

      assertThatThrownBy(() -> future.get(1, TimeUnit.SECONDS))
          .satisfies(
              thrown -> {
                JsonRpcException failure = failureCode(thrown);
                assertThat(failure.getErrorCode()).isEqualTo(IjsonrpcErrorCode.RESPONSE_TOO_LARGE);
                assertThat(failure.messageBytes())
                    .isEqualTo(JsonRpcMessageLimits.utf8Length(oversized))
                    .isGreaterThan(LIMIT);
                assertThat(failure.messageLimit()).isEqualTo(LIMIT);
              });
      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session).sendMessage(sent.capture());
      assertThat(sent.getValue().getPayload()).contains("\"method\":\"x.y\"").doesNotContain("中");
    } finally {
      release.countDown();
      executor.shutdownNow();
      client.shutdown();
    }
  }

  @Test
  void oversizedResponseWithoutPendingOnlyWarns() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      String oversized = "{\"jsonrpc\":\"2.0\",\"id\":99,\"result\":\"" + "中".repeat(200) + "\"}";
      long bytes = JsonRpcMessageLimits.utf8Length(oversized);
      assertThat(bytes).isGreaterThan(LIMIT);

      assertThatCode(
              () ->
                  new JsonRpcClientHandler(client, Runnable::run)
                      .handleTextMessage(session, new TextMessage(oversized)))
          .doesNotThrowAnyException();

      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .anySatisfy(
              message -> assertThat(message).contains("id=99", "bytes=" + bytes, "limit=" + LIMIT));
      verify(session, never()).sendMessage(any(TextMessage.class));
    } finally {
      logger.detachAppender(logs);
      client.shutdown();
    }
  }

  @Test
  void oversizedFrameWithoutMethodAndResultDoesNotFailMatchingPending() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));
      String oversized = "{\"jsonrpc\":\"2.0\",\"id\":1,\"foo\":\"" + "中".repeat(200) + "\"}";
      assertThat(JsonRpcMessageLimits.utf8Length(oversized)).isGreaterThan(LIMIT);

      assertThatCode(
              () ->
                  new JsonRpcClientHandler(client, Runnable::run)
                      .handleTextMessage(session, new TextMessage(oversized)))
          .doesNotThrowAnyException();

      assertThat(future).isNotDone();
      verify(session).sendMessage(any(TextMessage.class));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void completionCallbackRunsOnTheDeliveringThread() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));
      AtomicReference<Thread> callbackThread = new AtomicReference<>();
      future.whenComplete((response, error) -> callbackThread.set(Thread.currentThread()));

      new JsonRpcClientHandler(client, Runnable::run)
          .handleTextMessage(
              session, new TextMessage("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ok\"}"));

      assertThat(callbackThread.get()).isSameAs(Thread.currentThread());
    } finally {
      client.shutdown();
    }
  }

  @Test
  void invokeRejectsBlankMethodAndNonPositiveTimeout() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      assertThatThrownBy(() -> client.invoke(null, null, Duration.ofSeconds(1)))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("method must not be blank")
          .hasMessageContaining("method=null")
          .hasMessageContaining("provide a non-blank method name");
      assertThatThrownBy(() -> client.invoke(" ", null, Duration.ofSeconds(1)))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("method must not be blank")
          .hasMessageContaining("method= ")
          .hasMessageContaining("provide a non-blank method name");
      assertThatThrownBy(() -> client.invoke("x.y", null, null))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("timeout must be positive")
          .hasMessageContaining("timeout=null")
          .hasMessageContaining("provide a positive timeout");
      assertThatThrownBy(() -> client.invoke("x.y", null, Duration.ZERO))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("timeout must be positive")
          .hasMessageContaining("timeout=PT0S")
          .hasMessageContaining("provide a positive timeout");
      assertThatThrownBy(() -> client.invoke("x.y", null, Duration.ofMillis(-1)))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("timeout must be positive")
          .hasMessageContaining("timeout=PT-0.001S")
          .hasMessageContaining("provide a positive timeout");
      verify(session, never()).sendMessage(any(TextMessage.class));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void invokeAfterShutdownThrowsIllegalState() {
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    client.shutdown();

    assertThatThrownBy(() -> client.invoke("x.y", null, Duration.ofSeconds(5)))
        .isInstanceOf(InternalErrorException.class)
        .satisfies(
            thrown ->
                assertThat(((InternalErrorException) thrown).getErrorCode())
                    .isEqualTo(SystemErrorCode.ILLEGAL_STATE))
        .hasMessageContaining("client already shut down")
        .hasMessageContaining("clientState=STOPPED")
        .hasMessageContaining("create a new JsonRpcClient before invoking");
  }

  @Test
  void invokeWithoutConnectionFailsWithNoConnection() {
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));
      assertThatThrownBy(future::join)
          .satisfies(
              thrown ->
                  assertThat(failureCode(thrown).getErrorCode())
                      .isEqualTo(IjsonrpcErrorCode.NO_CONNECTION));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void invokeWithOversizedParamsFailsWithMessageTooLargeAndSendsNothing() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("x.y", Map.of("value", "x".repeat(LIMIT * 2)), Duration.ofSeconds(5));

      assertThatThrownBy(future::join)
          .satisfies(
              thrown -> {
                JsonRpcException failure = failureCode(thrown);
                assertThat(failure.getErrorCode()).isEqualTo(IjsonrpcErrorCode.MESSAGE_TOO_LARGE);
                assertThat(failure.messageBytes()).isGreaterThan(0);
              });
      verify(session, never()).sendMessage(any(TextMessage.class));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void invokeTimesOutWithInvokeTimeoutWhenNoResponseArrives() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofMillis(50));

      assertThatThrownBy(() -> future.get(2, TimeUnit.SECONDS))
          .satisfies(
              thrown ->
                  assertThat(failureCode(thrown).getErrorCode())
                      .isEqualTo(IjsonrpcErrorCode.INVOKE_TIMEOUT));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void invokeSendFailureFailsFutureWithConnectionFailed() throws Exception {
    WebSocketSession session = mockSession();
    doThrow(new IOException("pipe broken")).when(session).sendMessage(any(TextMessage.class));
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));

      assertThatThrownBy(future::join)
          .satisfies(
              thrown ->
                  assertThat(failureCode(thrown).getErrorCode())
                      .isEqualTo(IjsonrpcErrorCode.CONNECTION_FAILED));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void completedInvokeLeavesNoPendingEntryForLateFramesToMatch() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("x.y", null, Duration.ofMillis(100));
      client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ok\"}");
      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("ok");

      client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"duplicate\"}");

      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .contains("[ijsonrpc-client] unmatched response dropped, sessionId=session-1, id=1");
      assertThat(future).isCompleted();
      assertThat(future.join().result()).isEqualTo("ok");
    } finally {
      logger.detachAppender(logs);
      client.shutdown();
    }
  }

  @Test
  void responseCarryingBothResultAndErrorIsWarnedAndLeavesTheInvokePending() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));
      String invalid = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null,\"error\":null}";

      assertThatCode(() -> client.handleIncoming(session, invalid)).doesNotThrowAnyException();

      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .contains(
              "[ijsonrpc-client] inbound message failed, length="
                  + invalid.length()
                  + ", err=JsonRpcException:protocol-error");
      assertThat(future).isNotDone();

      client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ok\"}");
      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("ok");
    } finally {
      logger.detachAppender(logs);
      client.shutdown();
    }
  }

  @Test
  void responseWithoutPendingIsDroppedWithoutTouchingDispatcher() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcDispatcher dispatcher = mock(JsonRpcDispatcher.class);
    JsonRpcClient client = connectedClient(session, dispatcher, Runnable::run);
    try {
      assertThatCode(
              () ->
                  client.handleIncoming(
                      session, "{\"jsonrpc\":\"2.0\",\"id\":99,\"result\":\"late\"}"))
          .doesNotThrowAnyException();

      verify(dispatcher, never()).dispatch(any());
      verify(dispatcher, never()).dispatchAsync(any());
      verify(session, never()).sendMessage(any(TextMessage.class));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void responseFromStaleSessionDoesNotCompleteCurrentInvoke() throws Exception {
    WebSocketSession session = mockSession();
    WebSocketSession staleSession = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));

      client.handleIncoming(staleSession, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"stale\"}");

      assertThat(future).isNotDone();
      client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"current\"}");
      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("current");
    } finally {
      client.shutdown();
    }
  }

  @Test
  void staleAndUnmatchedResponsesWarnWithSessionId() throws Exception {
    WebSocketSession session = mockSession();
    WebSocketSession staleSession = mockSession();
    when(staleSession.getId()).thenReturn("stale-session");
    JsonRpcClient client = connectedClient(session);
    Logger logger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      client.handleIncoming(staleSession, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"stale\"}");
      client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"id\":99,\"result\":\"late\"}");

      assertThat(
              logs.list.stream()
                  .filter(event -> event.getLevel() == Level.WARN)
                  .map(ILoggingEvent::getFormattedMessage)
                  .toList())
          .contains(
              "[ijsonrpc-client] stale response ignored, sessionId=stale-session",
              "[ijsonrpc-client] unmatched response dropped, sessionId=session-1, id=99");
    } finally {
      logger.detachAppender(logs);
      client.shutdown();
    }
  }

  @Test
  void invokeFailsWithConnectionFailedWhenSchedulerStopsBeforeTimeoutScheduling() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    AtomicReference<JsonRpcClient> clientRef = new AtomicReference<>(client);
    try {
      when(session.isOpen())
          .thenAnswer(
              invocation -> {
                clientRef.get().shutdown();
                return true;
              });

      CompletableFuture<JsonRpcResponse> future = client.invoke("x.y", null, Duration.ofSeconds(5));

      assertThatThrownBy(future::join)
          .satisfies(
              thrown ->
                  assertThat(failureCode(thrown).getErrorCode())
                      .isEqualTo(IjsonrpcErrorCode.CONNECTION_FAILED));
      verify(session, never()).sendMessage(any(TextMessage.class));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void invokeDeliversErrorDataFromThePeerResponse() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("agent.register", null, Duration.ofSeconds(5));

      client.handleIncoming(
          session,
          "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32000,\"message\":\"conflict\",\"data\":{\"httpStatus\":409}}}");

      JsonRpcResponse response = future.get(1, TimeUnit.SECONDS);
      assertThat(response.id()).isEqualTo(1L);
      assertThat(response.result()).isNull();
      assertThat(response.error().code()).isEqualTo(-32_000);
      assertThat(response.error().message()).isEqualTo("conflict");
      assertThat(response.error().data()).isEqualTo(Map.of("httpStatus", 409));
    } finally {
      client.shutdown();
    }
  }

  @Test
  void invokeDeliversMethodNotFoundFromThePeerResponse() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("agent.register", null, Duration.ofSeconds(5));

      client.handleIncoming(
          session,
          "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32601,\"message\":\"method not found: agent.register\"}}");

      JsonRpcResponse response = future.get(1, TimeUnit.SECONDS);
      assertThat(response.result()).isNull();
      assertThat(response.error().code()).isEqualTo(JsonRpcError.METHOD_NOT_FOUND);
      assertThat(response.error().message()).isEqualTo("method not found: agent.register");
      assertThat(response.error().data()).isNull();
    } finally {
      client.shutdown();
    }
  }

  @Test
  void requestAndResponseSharingAnIdAreRoutedIndependently() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    dispatcher.register("slot.ping", req -> "pong");
    JsonRpcClient client = connectedClient(session, dispatcher, Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("agent.register", null, Duration.ofSeconds(5));

      handler.handleTextMessage(
          session, new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"slot.ping\",\"id\":1}"));
      assertThat(future).as("对端的请求帧不得完成 client 的在飞 invoke").isNotDone();

      handler.handleTextMessage(
          session, new TextMessage("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"registered\"}"));
      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("registered");

      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session, times(2)).sendMessage(sent.capture());
      assertThat(sent.getAllValues().get(0).getPayload())
          .contains("\"method\":\"agent.register\"")
          .contains("\"id\":1");
      assertThat(sent.getAllValues().get(1).getPayload())
          .contains("\"result\":\"pong\"")
          .contains("\"id\":1")
          .doesNotContain("\"method\"");
    } finally {
      client.shutdown();
    }
  }

  @Test
  void requestCarryingResultMemberDoesNotCompleteMatchingInvoke() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    dispatcher.register("slot.provision", req -> "provisioned");
    JsonRpcClient client = connectedClient(session, dispatcher, Runnable::run);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("agent.register", null, Duration.ofSeconds(5));

      handler.handleTextMessage(
          session,
          new TextMessage(
              "{\"jsonrpc\":\"2.0\",\"method\":\"slot.provision\",\"id\":1,\"result\":null}"));
      assertThat(future).as("带 method 的帧不得伪完成在飞 invoke").isNotDone();

      handler.handleTextMessage(
          session, new TextMessage("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"registered\"}"));
      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("registered");

      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session, times(2)).sendMessage(sent.capture());
      assertThat(sent.getAllValues().get(1).getPayload()).contains("\"result\":\"provisioned\"");
    } finally {
      client.shutdown();
    }
  }

  private static WebSocketSession mockSession() {
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    when(session.getId()).thenReturn("session-1");
    return session;
  }

  private static JsonRpcClient connectedClient(WebSocketSession session) throws Exception {
    return connectedClient(session, new JsonRpcDispatcher(), Runnable::run);
  }

  private static JsonRpcClient connectedClient(
      WebSocketSession session, JsonRpcDispatcher dispatcher, Executor executor) throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            dispatcher,
            executor,
            new ReconnectPolicy(60_000, 60_000),
            new PingPolicy(60_000, 60_000),
            LIMIT,
            wsClient,
            10_000);
    client.connect(URI.create("ws://localhost:9090/rpc"), "Bearer t");
    wsClient.awaitExecute(1);
    return client;
  }

  private static JsonRpcException failureCode(Throwable thrown) {
    Throwable cause =
        thrown instanceof CompletionException || thrown instanceof ExecutionException
            ? thrown.getCause()
            : thrown;
    assertThat(cause).isInstanceOf(JsonRpcException.class);
    return (JsonRpcException) cause;
  }
}
