/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.wxcount.common.exception.BadRequestException;
import com.wxcount.common.exception.InternalErrorException;
import com.wxcount.common.json.JacksonHelper;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.CloseStatus;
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

class JsonRpcServerCallTest {

  private static final Duration SILENCE = Duration.ofSeconds(30);
  private static final String CALL =
      "{\"jsonrpc\":\"2.0\",\"method\":\"x.y\",\"params\":{},\"id\":9}";

  private static WebSocketSession mockSession(String key) {
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    when(session.getId()).thenReturn("sess-" + key);
    Map<String, Object> attributes = new HashMap<>();
    attributes.put(JsonRpcServerHandler.ATTR_CONNECTION_KEY, key);
    when(session.getAttributes()).thenReturn(attributes);
    return session;
  }

  private static WebSocketSession openSession(JsonRpcServer server, String key) throws Exception {
    WebSocketSession session = mockSession(key);
    server.handler().afterConnectionEstablished(session);
    return session;
  }

  private static WebSocketSession openSessionUnchecked(JsonRpcServer server, String key) {
    try {
      return openSession(server, key);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static void push(JsonRpcServer server, WebSocketSession session) throws Exception {
    server.handler().handleMessage(session, new TextMessage(CALL));
  }

  private static JsonRpcResponse onlyResponse(JsonRpcServer server, WebSocketSession session)
      throws Exception {
    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    return server.codec().decodeResponse(sent.getValue().getPayload());
  }

  @Test
  void clientCallReachesOnCallAndResponseCarriesTheCallId() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    AtomicReference<String> receivedKey = new AtomicReference<>();
    AtomicReference<WebSocketSession> receivedSession = new AtomicReference<>();
    AtomicReference<JsonRpcRequest> received = new AtomicReference<>();
    server.onCall(
        (key, session, request) -> {
          receivedKey.set(key);
          receivedSession.set(session);
          received.set(request);
          return CompletableFuture.completedFuture(JsonRpcResponse.success(999L, "ok"));
        });
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    assertThat(receivedKey.get()).isEqualTo("agent-1");
    assertThat(receivedSession.get()).isSameAs(session);
    assertThat(received.get()).isNotNull();
    assertThat(received.get().id()).isEqualTo(9L);
    assertThat(received.get().method()).isEqualTo("x.y");
    JsonRpcResponse response = onlyResponse(server, session);
    assertThat(response.id()).as("响应 id 必须强制取请求 id，不能采用监听器返回值").isEqualTo(9L);
    assertThat(response.result()).isEqualTo("ok");
    assertThat(response.error()).isNull();
  }

  @Test
  void responseIsWrittenWhenTheListenerFutureCompletes() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    ArrayDeque<Runnable> queue = new ArrayDeque<>();
    server.setCallExecutor(queue::add);
    CompletableFuture<JsonRpcResponse> outcome = new CompletableFuture<>();
    server.onCall((key, session, request) -> outcome);
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);
    verify(session, never()).sendMessage(any(TextMessage.class));
    assertThat(queue).hasSize(1);
    queue.removeFirst().run();
    verify(session, never()).sendMessage(any(TextMessage.class));

    outcome.complete(JsonRpcResponse.success(9L, "later"));
    assertThat(onlyResponse(server, session).result()).isEqualTo("later");
  }

  @Test
  void applicationErrorPassesThroughWithStructuredData() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    server.onCall(
        (key, session, request) ->
            CompletableFuture.completedFuture(
                JsonRpcResponse.failure(
                    9L, JsonRpcError.applicationError("m", Map.of("httpStatus", 409)))));
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    JsonRpcResponse response = onlyResponse(server, session);
    assertThat(response.id()).isEqualTo(9L);
    assertThat(response.error().code()).isEqualTo(-32_000);
    assertThat(response.error().message()).isEqualTo("m");
    assertThat(response.error().data()).isEqualTo(Map.of("httpStatus", 409));
  }

  @Test
  void callWithoutListenerGetsMethodNotFound() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    JsonRpcResponse response = onlyResponse(server, session);
    assertThat(response.id()).isEqualTo(9L);
    assertThat(response.error().code()).isEqualTo(JsonRpcError.METHOD_NOT_FOUND);
  }

  @Test
  void listenerThrowingSynchronouslyMapsToInternalError() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    server.onCall(
        (key, session, request) -> {
          throw new IllegalStateException("listener bug");
        });
    WebSocketSession session = openSession(server, "agent-1");

    assertThatCode(() -> push(server, session)).doesNotThrowAnyException();

    JsonRpcResponse response = onlyResponse(server, session);
    assertThat(response.id()).isEqualTo(9L);
    assertThat(response.error().code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
    assertThat(response.error().message()).contains("listener bug");
  }

  @Test
  void listenerFutureFailingMapsToInternalError() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    server.onCall(
        (key, session, request) ->
            CompletableFuture.failedFuture(new IllegalArgumentException("future bug")));
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    JsonRpcResponse response = onlyResponse(server, session);
    assertThat(response.id()).isEqualTo(9L);
    assertThat(response.error().code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
    assertThat(response.error().message()).contains("future bug");
  }

  @Test
  void listenerFailuresAreLoggedAtErrorWithStackTraceKeyMethodAndId() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    CompletableFuture<JsonRpcResponse> outcome = new CompletableFuture<>();
    server.setCallExecutor(Runnable::run);
    server.onCall(
        (key, session, request) -> {
          if ("x.sync".equals(request.method())) {
            throw new IllegalStateException("listener bug");
          }
          return outcome;
        });
    WebSocketSession session = openSession(server, "agent-1");
    Logger serverLogger = (Logger) LoggerFactory.getLogger(JsonRpcServer.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    serverLogger.addAppender(appender);
    try {
      server
          .handler()
          .handleMessage(
              session, new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"x.sync\",\"id\":9}"));
      server
          .handler()
          .handleMessage(
              session, new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"x.async\",\"id\":10}"));
      outcome.completeExceptionally(new IllegalArgumentException("future bug"));

      List<ILoggingEvent> failures =
          appender.list.stream()
              .filter(event -> event.getLevel() == Level.ERROR)
              .filter(event -> event.getFormattedMessage().contains("call failed"))
              .toList();
      assertThat(failures).hasSize(2);
      assertThat(failures.get(0).getFormattedMessage())
          .contains("key=agent-1")
          .contains("method=x.sync")
          .contains("id=9");
      assertThat(failures.get(0).getThrowableProxy())
          .isNotNull()
          .satisfies(proxy -> assertThat(proxy.getMessage()).isEqualTo("listener bug"));
      assertThat(failures.get(1).getFormattedMessage())
          .contains("key=agent-1")
          .contains("method=x.async")
          .contains("id=10");
      assertThat(failures.get(1).getThrowableProxy())
          .isNotNull()
          .satisfies(proxy -> assertThat(proxy.getMessage()).isEqualTo("future bug"));

      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session, times(2)).sendMessage(sent.capture());
      assertThat(server.codec().decodeResponse(sent.getAllValues().get(0).getPayload()).error())
          .satisfies(error -> assertThat(error.code()).isEqualTo(JsonRpcError.INTERNAL_ERROR));
      assertThat(server.codec().decodeResponse(sent.getAllValues().get(1).getPayload()).error())
          .satisfies(error -> assertThat(error.code()).isEqualTo(JsonRpcError.INTERNAL_ERROR));
    } finally {
      serverLogger.detachAppender(appender);
    }
  }

  @Test
  void listenerErrorIsAnsweredWithInternalErrorAndLoggedAtError() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    server.onCall(
        (key, session, request) -> {
          if ("x.sync".equals(request.method())) {
            throw new NoClassDefFoundError("host class missing");
          }
          return CompletableFuture.failedFuture(new NoClassDefFoundError("async class missing"));
        });
    WebSocketSession session = openSession(server, "agent-1");
    Logger serverLogger = (Logger) LoggerFactory.getLogger(JsonRpcServer.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    serverLogger.addAppender(appender);
    try {
      assertThatCode(
              () ->
                  server
                      .handler()
                      .handleMessage(
                          session,
                          new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"x.sync\",\"id\":9}")))
          .doesNotThrowAnyException();
      assertThatCode(
              () ->
                  server
                      .handler()
                      .handleMessage(
                          session,
                          new TextMessage(
                              "{\"jsonrpc\":\"2.0\",\"method\":\"x.async\",\"id\":10}")))
          .doesNotThrowAnyException();

      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session, times(2)).sendMessage(sent.capture());
      JsonRpcResponse sync = server.codec().decodeResponse(sent.getAllValues().get(0).getPayload());
      assertThat(sync.id()).isEqualTo(9L);
      assertThat(sync.error().code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
      assertThat(sync.error().message()).isEqualTo("host class missing");
      JsonRpcResponse async =
          server.codec().decodeResponse(sent.getAllValues().get(1).getPayload());
      assertThat(async.id()).isEqualTo(10L);
      assertThat(async.error().code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
      assertThat(async.error().message()).isEqualTo("async class missing");
      assertThat(
              appender.list.stream()
                  .filter(event -> event.getLevel() == Level.ERROR)
                  .filter(event -> event.getFormattedMessage().contains("call failed"))
                  .map(ILoggingEvent::getThrowableProxy)
                  .toList())
          .hasSize(2)
          .allSatisfy(
              proxy ->
                  assertThat(proxy.getMessage()).isIn("host class missing", "async class missing"));
    } finally {
      serverLogger.detachAppender(appender);
    }
  }

  static final class UnencodableResult {

    public String getValue() {
      throw new IllegalStateException("getter bug");
    }
  }

  @Test
  void unencodableCallResultIsAnsweredWithCompactInternalErrorAndLoggedAtError() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    ArrayDeque<Runnable> queue = new ArrayDeque<>();
    server.setCallExecutor(queue::add);
    CompletableFuture<JsonRpcResponse> outcome = new CompletableFuture<>();
    server.onCall((key, session, request) -> outcome);
    WebSocketSession session = openSession(server, "agent-1");
    push(server, session);
    assertThat(queue).hasSize(1);
    queue.removeFirst().run();
    Logger serverLogger = (Logger) LoggerFactory.getLogger(JsonRpcServer.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    serverLogger.addAppender(appender);
    try {
      assertThatCode(() -> outcome.complete(JsonRpcResponse.success(9L, new UnencodableResult())))
          .doesNotThrowAnyException();

      JsonRpcResponse response = onlyResponse(server, session);
      assertThat(response.id()).isEqualTo(9L);
      assertThat(response.error().code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
      assertThat(response.result()).isNull();
      List<ILoggingEvent> encodingFailures =
          appender.list.stream()
              .filter(event -> event.getLevel() == Level.ERROR)
              .filter(
                  event -> event.getFormattedMessage().contains("call response encoding failed"))
              .toList();
      assertThat(encodingFailures).hasSize(1);
      assertThat(encodingFailures.get(0).getFormattedMessage())
          .contains("key=agent-1")
          .contains("method=x.y")
          .contains("id=9");
      assertThat(encodingFailures.get(0).getThrowableProxy()).isNotNull();
    } finally {
      serverLogger.detachAppender(appender);
    }
  }

  @Test
  void listenerReturningNullDoesNotWriteResponse() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    server.onCall((key, session, request) -> null);
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void listenerCompletingNullResponseDoesNotWriteResponse() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    server.onCall((key, session, request) -> CompletableFuture.completedFuture(null));
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void listenerThrowingWithoutMessageUsesExceptionToString() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    server.onCall(
        (key, session, request) -> {
          throw new IllegalStateException();
        });
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    assertThat(onlyResponse(server, session).error().message())
        .isEqualTo("java.lang.IllegalStateException");
  }

  @Test
  void oversizedCallResponseIsReplacedByCompactResponseTooLarge() throws Exception {
    int limit = 512;
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, limit);
    server.setCallExecutor(Runnable::run);
    server.onCall(
        (key, session, request) ->
            CompletableFuture.completedFuture(JsonRpcResponse.success(9L, "x".repeat(limit * 4))));
    WebSocketSession session = openSession(server, "agent-1");

    push(server, session);

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    String payload = sent.getValue().getPayload();
    assertThat(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
        .isLessThanOrEqualTo(limit);
    JsonRpcResponse response = server.codec().decodeResponse(payload);
    assertThat(response.id()).isEqualTo(9L);
    assertThat(response.error().code()).isEqualTo(JsonRpcError.RESPONSE_TOO_LARGE);
    assertThat(response.error().data()).isInstanceOf(Map.class);
  }

  @Test
  void callExecutorRejectionAnswersInternalError() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(
        command -> {
          throw new RejectedExecutionException("queue full");
        });
    AtomicInteger calls = new AtomicInteger();
    server.onCall(
        (key, session, request) -> {
          calls.incrementAndGet();
          return CompletableFuture.completedFuture(null);
        });
    WebSocketSession session = openSession(server, "agent-1");

    assertThatCode(() -> push(server, session)).doesNotThrowAnyException();

    assertThat(calls).hasValue(0);
    JsonRpcResponse response = onlyResponse(server, session);
    assertThat(response.id()).isEqualTo(9L);
    assertThat(response.error().code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
  }

  @Test
  void onCallBeforeSetCallExecutorFailsFastWithGuidance() {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    assertThatThrownBy(
            () -> server.onCall((key, session, request) -> CompletableFuture.completedFuture(null)))
        .isInstanceOf(InternalErrorException.class)
        .hasMessageContaining("call executor must be set before onCall")
        .hasMessageContaining("callExecutor=null")
        .hasMessageContaining("call setCallExecutor(Executor) before onCall");
    assertThatThrownBy(() -> server.setCallExecutor(null))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("call executor must not be null")
        .hasMessageContaining("callExecutor=null")
        .hasMessageContaining("pass a non-null executor");
  }

  @Test
  void slowCallDoesNotBlockPingPongOnTheSameConnection() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    server.setCallExecutor(
        command ->
            new Thread(
                    () -> {
                      entered.countDown();
                      try {
                        release.await(5, TimeUnit.SECONDS);
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                      }
                      command.run();
                    })
                .start());
    server.onCall(
        (key, session, request) ->
            CompletableFuture.completedFuture(JsonRpcResponse.success(9L, "ok")));
    WebSocketSession session = openSession(server, "agent-1");
    try {
      push(server, session);
      assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

      server
          .handler()
          .handleMessage(session, new TextMessage("{\"jsonrpc\":\"2.0\",\"method\":\"_ping\"}"));

      ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
      verify(session).sendMessage(sent.capture());
      assertThat(server.codec().decodeRequest(sent.getValue().getPayload()).method())
          .isEqualTo("_pong");
    } finally {
      release.countDown();
    }
  }

  @Test
  void responseGoesToTheConnectionThatReceivedTheCall() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    ArrayDeque<Runnable> queue = new ArrayDeque<>();
    server.setCallExecutor(queue::add);
    CompletableFuture<JsonRpcResponse> outcome = new CompletableFuture<>();
    server.onCall((key, session, request) -> outcome);
    WebSocketSession oldSession = openSession(server, "agent-1");
    push(server, oldSession);
    assertThat(queue).hasSize(1);
    queue.removeFirst().run();

    WebSocketSession newSession = openSession(server, "agent-1");
    outcome.complete(JsonRpcResponse.success(9L, "late"));

    assertThat(onlyResponse(server, oldSession).result()).isEqualTo("late");
    verify(newSession, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void callFromStaleSessionIsDroppedWithoutReachingListener() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    server.setCallExecutor(Runnable::run);
    AtomicInteger calls = new AtomicInteger();
    server.onCall(
        (key, session, request) -> {
          calls.incrementAndGet();
          return CompletableFuture.completedFuture(null);
        });
    WebSocketSession oldSession = openSession(server, "agent-1");
    WebSocketSession newSession = openSession(server, "agent-1");

    push(server, oldSession);

    assertThat(calls).hasValue(0);
    verify(oldSession, never()).sendMessage(any(TextMessage.class));
    verify(newSession, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void supersedingBetweenOwnershipCheckAndCaptureWritesOnlyOldConnection() throws Exception {
    AtomicReference<WebSocketSession> replacement = new AtomicReference<>();
    JsonRpcServer server =
        new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE) {
          @Override
          JsonRpcConnection ownedConnection(String key, WebSocketSession session) {
            JsonRpcConnection conn = super.ownedConnection(key, session);
            if (conn != null) {
              replacement.set(openSessionUnchecked(this, key));
            }
            return conn;
          }
        };
    server.setCallExecutor(Runnable::run);
    AtomicReference<WebSocketSession> listenerSession = new AtomicReference<>();
    server.onCall(
        (key, session, request) -> {
          listenerSession.set(session);
          return CompletableFuture.completedFuture(JsonRpcResponse.success(9L, "ok"));
        });
    WebSocketSession oldSession = openSession(server, "agent-1");

    push(server, oldSession);

    ArgumentCaptor<TextMessage> oldSent = ArgumentCaptor.forClass(TextMessage.class);
    verify(oldSession).sendMessage(oldSent.capture());
    assertThat(server.codec().decodeResponse(oldSent.getValue().getPayload()).result())
        .isEqualTo("ok");
    assertThat(listenerSession.get()).isSameAs(oldSession);
    verify(replacement.get(), never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void disconnectBetweenOwnershipCheckAndCaptureStillWritesOnlyOldConnection() throws Exception {
    JsonRpcServer server =
        new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE) {
          @Override
          JsonRpcConnection ownedConnection(String key, WebSocketSession session) {
            JsonRpcConnection conn = super.ownedConnection(key, session);
            if (conn != null) {
              handler().afterConnectionClosed(session, CloseStatus.NORMAL);
            }
            return conn;
          }
        };
    server.setCallExecutor(Runnable::run);
    WebSocketSession oldSession = openSession(server, "agent-1");

    push(server, oldSession);

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(oldSession).sendMessage(sent.capture());
    JsonRpcResponse response = server.codec().decodeResponse(sent.getValue().getPayload());
    assertThat(response.id()).isEqualTo(9L);
    assertThat(response.error().code()).isEqualTo(JsonRpcError.METHOD_NOT_FOUND);
  }

  @Test
  void callResponseWriteFailureDoesNotEscapeOrReachReplacementSession() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE);
    ArrayDeque<Runnable> queue = new ArrayDeque<>();
    server.setCallExecutor(queue::add);
    CompletableFuture<JsonRpcResponse> outcome = new CompletableFuture<>();
    server.onCall((key, session, request) -> outcome);
    WebSocketSession oldSession = openSession(server, "agent-1");
    doThrow(new java.io.IOException("closed")).when(oldSession).sendMessage(any(TextMessage.class));
    push(server, oldSession);
    assertThat(queue).hasSize(1);
    queue.removeFirst().run();

    WebSocketSession newSession = openSession(server, "agent-1");
    Logger serverLogger = (Logger) LoggerFactory.getLogger(JsonRpcServer.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    serverLogger.addAppender(appender);
    try {
      assertThatCode(() -> outcome.complete(JsonRpcResponse.success(9L, "ok")))
          .doesNotThrowAnyException();

      assertThat(
              appender.list.stream()
                  .map(ILoggingEvent::getFormattedMessage)
                  .filter(message -> message.contains("call response write failed"))
                  .count())
          .as("写失败必须由库记录 WARN，不能只依赖 CompletableFuture 吞掉依赖阶段异常")
          .isEqualTo(1);
    } finally {
      serverLogger.detachAppender(appender);
    }

    verify(oldSession).sendMessage(any(TextMessage.class));
    verify(newSession, never()).sendMessage(any(TextMessage.class));
  }
}
