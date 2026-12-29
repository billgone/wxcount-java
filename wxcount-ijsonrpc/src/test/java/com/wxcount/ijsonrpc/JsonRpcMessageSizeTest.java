/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.wxcount.common.exception.BadRequestException;
import com.wxcount.common.json.JacksonHelper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatcher;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JsonRpcMessageSizeTest {

  private static final String KEY = "agent-1";
  private static final Duration SILENCE = Duration.ofSeconds(30);
  private static final int LIMIT = 512;

  private static WebSocketSession mockSession() {
    return mockSessionWithKey(KEY);
  }

  private static WebSocketSession mockSessionWithKey(String key) {
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    when(session.getId()).thenReturn("sess-" + key);
    Map<String, Object> attributes = new HashMap<>();
    attributes.put(JsonRpcServerHandler.ATTR_CONNECTION_KEY, key);
    when(session.getAttributes()).thenReturn(attributes);
    return session;
  }

  private static JsonRpcServer serverWithSession(WebSocketSession session) throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, LIMIT);
    server.handler().afterConnectionEstablished(session);
    return server;
  }

  private static JsonRpcException failureCode(Throwable thrown) {
    Throwable cause = thrown instanceof CompletionException ? thrown.getCause() : thrown;
    assertThat(cause).isInstanceOf(JsonRpcException.class);
    return (JsonRpcException) cause;
  }

  @Test
  void oversizedInvokeFailsWithMessageTooLargeAndNothingReachesTheSocket() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);

    CompletableFuture<JsonRpcResponse> future =
        server.invoke(
            KEY, "slot.acquire", Map.of("sql", "x".repeat(LIMIT * 2)), Duration.ofSeconds(5));

    assertThatThrownBy(future::join)
        .satisfies(
            thrown -> {
              JsonRpcException failure = failureCode(thrown);
              assertThat(failure.getErrorCode()).isEqualTo(IjsonrpcErrorCode.MESSAGE_TOO_LARGE);
              assertThat(failure.messageBytes()).isGreaterThan(LIMIT);
              assertThat(failure.messageLimit()).isEqualTo(LIMIT);

              assertThat(failure.getMessage()).contains("slot.acquire").contains("limit=" + LIMIT);
            });
    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void oversizedInvokeRegistersNoPendingCorrelationOrTimeout() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    List<String> lateResults = new java.util.ArrayList<>();
    server.setLateResultHandler(
        (key, correlation, response) -> lateResults.add(key + ":" + correlation));

    server
        .invoke(
            KEY,
            "slot.acquire",
            Map.of("sql", "x".repeat(LIMIT * 2)),
            Duration.ofMillis(200),
            "op-1")
        .exceptionally(ignored -> null);

    server
        .handler()
        .handleMessage(session, new TextMessage("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null}"));
    assertThat(lateResults).containsExactly(KEY + ":null");
    verify(session, never()).sendMessage(any(TextMessage.class));

    Thread.sleep(300);
    assertThat(lateResults).containsExactly(KEY + ":null");
    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void messageExactlyAtLimitIsSentAndOneByteOverIsRejected() throws Exception {
    WebSocketSession session = mockSession();
    Map<String, Object> params = Map.of("sql", "x".repeat(600));
    int exact =
        new JsonRpcCodec(JacksonHelper.DEFAULT)
            .encodeRequest(JsonRpcRequest.call("slot.acquire", params, 1))
            .getBytes(StandardCharsets.UTF_8)
            .length;

    WebSocketSession atLimit = mockSession();
    JsonRpcServer exactServer = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, exact);
    exactServer.handler().afterConnectionEstablished(atLimit);
    CompletableFuture<JsonRpcResponse> sent =
        exactServer.invoke(KEY, "slot.acquire", params, Duration.ofSeconds(5));
    assertThat(sent).isNotDone();
    verify(atLimit).sendMessage(any(TextMessage.class));

    WebSocketSession overLimit = mockSession();
    JsonRpcServer oneByteLess = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, exact - 1);
    oneByteLess.handler().afterConnectionEstablished(overLimit);
    assertThatThrownBy(
            () -> oneByteLess.invoke(KEY, "slot.acquire", params, Duration.ofSeconds(5)).join())
        .satisfies(
            thrown ->
                assertThat(failureCode(thrown).getErrorCode())
                    .isEqualTo(IjsonrpcErrorCode.MESSAGE_TOO_LARGE));
    verify(overLimit, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void limitCountsUtf8BytesNotCharacters() throws Exception {
    Map<String, Object> ascii = Map.of("sql", "a".repeat(600));
    int asciiBytes =
        new JsonRpcCodec(JacksonHelper.DEFAULT)
            .encodeRequest(JsonRpcRequest.call("slot.acquire", ascii, 1))
            .getBytes(StandardCharsets.UTF_8)
            .length;

    WebSocketSession session = mockSession();
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, asciiBytes);
    server.handler().afterConnectionEstablished(session);

    assertThatThrownBy(
            () ->
                server
                    .invoke(
                        KEY, "slot.acquire", Map.of("sql", "中".repeat(600)), Duration.ofSeconds(5))
                    .join())
        .satisfies(
            thrown ->
                assertThat(failureCode(thrown).getErrorCode())
                    .isEqualTo(IjsonrpcErrorCode.MESSAGE_TOO_LARGE));
    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void inboundResponseAboveUtf8LimitFailsOnlyPendingAndConnectionSurvives() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    CompletableFuture<JsonRpcResponse> pending =
        server.invoke(KEY, "math.add", null, Duration.ofSeconds(5));
    String oversized = codec.encodeResponse(JsonRpcResponse.success(1, "中".repeat(300)));
    assertThat(oversized.length()).isLessThan(LIMIT);
    assertThat(JsonRpcMessageLimits.utf8Length(oversized)).isGreaterThan(LIMIT);

    server.handler().handleMessage(session, new TextMessage(oversized));

    assertThatThrownBy(pending::join)
        .satisfies(
            thrown ->
                assertThat(failureCode(thrown).getErrorCode())
                    .isEqualTo(IjsonrpcErrorCode.RESPONSE_TOO_LARGE));
    CompletableFuture<JsonRpcResponse> next =
        server.invoke(KEY, "math.add", null, Duration.ofSeconds(5));
    server
        .handler()
        .handleMessage(
            session, new TextMessage(codec.encodeResponse(JsonRpcResponse.success(2, "ok"))));
    assertThat(next.join().result()).isEqualTo("ok");
    assertThat(session.isOpen()).isTrue();
  }

  @Test
  void oversizedNotifyIsRejectedBeforeTheSocket() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);

    assertThatThrownBy(
            () ->
                new JsonRpcConnection(
                        server, KEY, session, new JsonRpcCodec(JacksonHelper.DEFAULT), LIMIT)
                    .sendNotify("_ack", Map.of("ackId", "x".repeat(LIMIT * 2))))
        .satisfies(
            thrown ->
                assertThat(failureCode(thrown).getErrorCode())
                    .isEqualTo(IjsonrpcErrorCode.MESSAGE_TOO_LARGE));
    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void serverRaisesSessionTextBufferToLimitOnConnect() throws Exception {
    WebSocketSession session = mockSession();

    serverWithSession(session);

    verify(session).setTextMessageSizeLimit(LIMIT);
  }

  @Test
  void limitBelowCompactErrorMinimumIsRejected() {
    int tooSmall = JsonRpcMessageLimits.LOWEST_ALLOWED_MAX_MESSAGE_BYTES - 1;
    assertThatThrownBy(() -> new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, tooSmall))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("maxMessageBytes must be between");
    assertThatThrownBy(
            () ->
                new JsonRpcClient(
                    JacksonHelper.DEFAULT,
                    new JsonRpcDispatcher(),
                    Runnable::run,
                    new ReconnectPolicy(60_000, 60_000),
                    new PingPolicy(20, 60_000),
                    tooSmall))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("maxMessageBytes must be between");
  }

  @Test
  void limitAboveHighestAllowedIsRejectedOnBothEnds() {
    int tooLarge = JsonRpcMessageLimits.HIGHEST_ALLOWED_MAX_MESSAGE_BYTES + 1;
    assertThatThrownBy(() -> new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, tooLarge))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("maxMessageBytes must be between");
    assertThatThrownBy(
            () ->
                new JsonRpcClient(
                    JacksonHelper.DEFAULT,
                    new JsonRpcDispatcher(),
                    Runnable::run,
                    new ReconnectPolicy(60_000, 60_000),
                    new PingPolicy(20, 60_000),
                    tooLarge))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("maxMessageBytes must be between");

    JsonRpcServer atCeiling =
        new JsonRpcServer(
            JacksonHelper.DEFAULT, SILENCE, JsonRpcMessageLimits.HIGHEST_ALLOWED_MAX_MESSAGE_BYTES);
    atCeiling.shutdown();
    JsonRpcClient clientAtCeiling =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(60_000, 60_000),
            new PingPolicy(20, 60_000),
            JsonRpcMessageLimits.HIGHEST_ALLOWED_MAX_MESSAGE_BYTES);
    clientAtCeiling.shutdown();
  }

  @Test
  void sixArgPublicConstructorAppliesConfiguredLimit() {
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(60_000, 60_000),
            new PingPolicy(20, 60_000),
            LIMIT);
    assertThat(client.maxMessageBytes()).isEqualTo(LIMIT);
    client.shutdown();
  }

  @Test
  void defaultLimitIsEightMebibytesOnBothEnds() {

    assertThat(JsonRpcMessageLimits.DEFAULT_MAX_MESSAGE_BYTES).isEqualTo(8 * 1024 * 1024);
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT);
    WebSocketSession session = mockSession();
    server.handler().afterConnectionEstablished(session);
    verify(session).setTextMessageSizeLimit(8 * 1024 * 1024);
    server.shutdown();

    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    assertThat(client.maxMessageBytes()).isEqualTo(8 * 1024 * 1024);
    client.shutdown();
  }

  private static JsonRpcClient connectedClient(WebSocketSession session) throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(60_000, 60_000),
            new PingPolicy(20, 60_000),
            LIMIT,
            wsClient,
            10_000);
    client.connect(java.net.URI.create("ws://localhost:9090/rpc"), "Bearer t");
    wsClient.awaitExecute(1);
    return client;
  }

  @Test
  void oversizedClientNotifyIsDroppedWithWarningAndNotSent() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);

    assertThat(client.canNotify("agent.results", List.of(Map.of("result", "small")))).isTrue();
    assertThat(client.canNotify("agent.results", List.of(Map.of("result", "x".repeat(LIMIT * 2)))))
        .isFalse();
    assertThat(client.notifySize("agent.results", List.of(Map.of("result", "x".repeat(LIMIT * 2)))))
        .isGreaterThan(client.maxMessageBytes());
    client.notify("agent.results", List.of(Map.of("result", "x".repeat(LIMIT * 2))));

    verify(session, never())
        .sendMessage(
            argThat((TextMessage message) -> message.getPayload().contains("agent.results")));
    client.shutdown();
  }

  @Test
  void inboundCallAboveUtf8LimitGetsCompactErrorAndConnectionSurvives() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    String oversized =
        codec.encodeRequest(JsonRpcRequest.call("echo", Map.of("text", "中".repeat(300)), 77));
    assertThat(oversized.length()).isLessThan(LIMIT);
    assertThat(JsonRpcMessageLimits.utf8Length(oversized)).isGreaterThan(LIMIT);

    handler.handleTextMessage(session, new TextMessage(oversized));
    handler.handleTextMessage(
        session,
        new TextMessage(
            codec.encodeRequest(JsonRpcRequest.call("echo", Map.of("text", "ok"), 78))));

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session, atLeast(2)).sendMessage(sent.capture());
    List<JsonRpcResponse> responses =
        sent.getAllValues().stream()
            .map(TextMessage::getPayload)
            .filter(payload -> payload.contains("\"id\""))
            .map(codec::decodeResponse)
            .toList();
    JsonRpcResponse rejected =
        responses.stream().filter(response -> response.id() == 77L).findFirst().orElseThrow();
    assertThat(rejected.error().code()).isEqualTo(JsonRpcError.REQUEST_TOO_LARGE);
    assertThat(rejected.error().data()).isNotNull();
    JsonRpcResponse next =
        responses.stream().filter(response -> response.id() == 78L).findFirst().orElseThrow();
    assertThat(next.error().code()).isEqualTo(JsonRpcError.METHOD_NOT_FOUND);
    assertThat(session.isOpen()).isTrue();
    client.shutdown();
  }

  @Test
  void oversizedResponseIsReplacedByCompactErrorResponseKeepingTheCallId() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    dispatcher.register("slot.probe_logs", req -> Map.of("lines", "x".repeat(LIMIT * 4)));
    JsonRpcClient responding =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            dispatcher,
            Runnable::run,
            new ReconnectPolicy(60_000, 60_000),
            new PingPolicy(20, 60_000),
            LIMIT,
            new ScriptedWebSocketClient(),
            10_000);
    responding.handleIncoming(
        session, "{\"jsonrpc\":\"2.0\",\"method\":\"slot.probe_logs\",\"id\":77}");

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    String payload = sent.getValue().getPayload();
    assertThat(payload.getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(LIMIT);
    JsonRpcResponse error = new JsonRpcCodec(JacksonHelper.DEFAULT).decodeResponse(payload);
    assertThat(error.id()).isEqualTo(77L);
    assertThat(error.error().code()).isEqualTo(JsonRpcError.RESPONSE_TOO_LARGE);
    assertThat(error.error().data()).isNotNull();
    responding.shutdown();
    client.shutdown();
  }

  @Test
  void responseWithinLimitIsWrittenVerbatim() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcDispatcher dispatcher = new JsonRpcDispatcher();
    dispatcher.register("math.add", req -> Map.of("sum", 5));
    JsonRpcClient responding =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            dispatcher,
            Runnable::run,
            new ReconnectPolicy(60_000, 60_000),
            new PingPolicy(20, 60_000),
            LIMIT,
            new ScriptedWebSocketClient(),
            10_000);
    responding.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"method\":\"math.add\",\"id\":1}");

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    assertThat(sent.getValue().getPayload()).contains("\"sum\":5").contains("\"id\":1");
    responding.shutdown();
  }

  @Test
  void oversizedInboundCallFromClientGetsCompactRequestTooLargeAndNeverReachesListener()
      throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    List<String> notified = new java.util.ArrayList<>();
    server.onNotify((key, request) -> notified.add(request.method()));

    String oversizedCall =
        codec.encodeRequest(
            JsonRpcRequest.call("agent.register", Map.of("data", "中".repeat(200)), 7L));
    assertThat(JsonRpcMessageLimits.utf8Length(oversizedCall)).isGreaterThan(LIMIT);
    server.handler().handleMessage(session, new TextMessage(oversizedCall));

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    String payload = sent.getValue().getPayload();
    assertThat(payload.getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(LIMIT);
    JsonRpcResponse response = codec.decodeResponse(payload);
    assertThat(response.id()).isEqualTo(7L);
    assertThat(response.error().code()).isEqualTo(JsonRpcError.REQUEST_TOO_LARGE);
    assertThat(response.error().data()).isInstanceOf(Map.class);
    assertThat(notified).isEmpty();
  }

  @Test
  void oversizedInboundCallWriteFailureOnlyWarns() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    doThrow(new java.io.IOException("closed")).when(session).sendMessage(any(TextMessage.class));
    String oversizedCall =
        new JsonRpcCodec(JacksonHelper.DEFAULT)
            .encodeRequest(
                JsonRpcRequest.call("agent.register", Map.of("data", "中".repeat(200)), 7L));
    Logger serverLogger = (Logger) LoggerFactory.getLogger(JsonRpcServer.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    serverLogger.addAppender(appender);
    try {
      server.handler().handleMessage(session, new TextMessage(oversizedCall));

      verify(session).sendMessage(any(TextMessage.class));
      assertThat(
              appender.list.stream()
                  .map(ILoggingEvent::getFormattedMessage)
                  .filter(message -> message.contains("oversized inbound call error write failed"))
                  .count())
          .isEqualTo(1);
    } finally {
      serverLogger.detachAppender(appender);
    }
  }

  @Test
  void oversizedInboundNotifyDoesNotReachListener() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    List<String> notified = new java.util.ArrayList<>();
    server.onNotify((key, request) -> notified.add(request.method()));

    String oversizedNotify =
        codec.encodeRequest(
            JsonRpcRequest.notify("agent.register", Map.of("data", "中".repeat(200))));
    assertThat(JsonRpcMessageLimits.utf8Length(oversizedNotify)).isGreaterThan(LIMIT);
    server.handler().handleMessage(session, new TextMessage(oversizedNotify));

    assertThat(notified).isEmpty();
    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void oversizedInboundResponseWithoutPendingIsReportedToLateResultHook() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    List<String> lateCorrelations = new java.util.ArrayList<>();
    List<JsonRpcResponse> lateResponses = new java.util.ArrayList<>();
    server.setLateResultHandler(
        (key, correlation, response) -> {
          lateCorrelations.add(correlation);
          lateResponses.add(response);
        });

    String oversized = codec.encodeResponse(JsonRpcResponse.success(99L, "中".repeat(200)));
    assertThat(JsonRpcMessageLimits.utf8Length(oversized)).isGreaterThan(LIMIT);
    server.handler().handleMessage(session, new TextMessage(oversized));

    assertThat(lateResponses).hasSize(1);
    assertThat(lateResponses.get(0).id()).isEqualTo(99L);
    assertThat(lateResponses.get(0).error().code()).isEqualTo(JsonRpcError.RESPONSE_TOO_LARGE);
    assertThat(lateResponses.get(0).error().data()).isInstanceOf(Map.class);
    assertThat(lateCorrelations).containsExactly((String) null);
    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void oversizedResponseFromStaleSessionLeavesCurrentPendingAlone() throws Exception {
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    WebSocketSession staleSession = mockSession();
    JsonRpcServer server = serverWithSession(staleSession);
    List<String> lateResults = new java.util.ArrayList<>();
    server.setLateResultHandler(
        (key, correlation, response) ->
            lateResults.add(key + ":" + correlation + ":" + response.error().code()));
    WebSocketSession currentSession = mockSession();
    server.handler().afterConnectionEstablished(currentSession);

    CompletableFuture<JsonRpcResponse> pending =
        server.invoke(KEY, "math.add", null, Duration.ofSeconds(5));
    String oversized = codec.encodeResponse(JsonRpcResponse.success(1L, "中".repeat(200)));

    server.handler().handleMessage(staleSession, new TextMessage(oversized));
    assertThat(pending).as("stale session must not touch current pending").isNotDone();
    assertThat(lateResults).containsExactly(KEY + ":null:" + JsonRpcError.RESPONSE_TOO_LARGE);

    server
        .handler()
        .handleMessage(
            currentSession,
            new TextMessage(codec.encodeResponse(JsonRpcResponse.success(1L, "ok"))));
    assertThat(pending.join().result()).isEqualTo("ok");
    assertThat(lateResults).hasSize(1);
  }

  @Test
  void oversizedResponseFromUnregisteredKeyGoesToLateResultWithNullCorrelation() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    List<String> lateResults = new java.util.ArrayList<>();
    server.setLateResultHandler(
        (key, correlation, response) ->
            lateResults.add(key + ":" + correlation + ":" + response.error().code()));

    WebSocketSession stranger = mockSessionWithKey("agent-unknown");
    String oversized = codec.encodeResponse(JsonRpcResponse.success(5L, "中".repeat(200)));
    server.handler().handleMessage(stranger, new TextMessage(oversized));

    assertThat(lateResults)
        .containsExactly("agent-unknown:null:" + JsonRpcError.RESPONSE_TOO_LARGE);
    verify(session, never()).sendMessage(any(TextMessage.class));
  }

  @Test
  void oversizedNonObjectJsonFrameGoesThroughTreeDecodeParseError() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    List<String> lateResults = new java.util.ArrayList<>();
    server.setLateResultHandler((key, correlation, response) -> lateResults.add(key));
    List<String> notified = new java.util.ArrayList<>();
    server.onNotify((key, request) -> notified.add(request.method()));

    String oversizedArray = "[" + "1,".repeat(400) + "1]";
    assertThat(JsonRpcMessageLimits.utf8Length(oversizedArray)).isGreaterThan(LIMIT);
    server.handler().handleMessage(session, new TextMessage(oversizedArray));

    verify(session, never()).sendMessage(any(TextMessage.class));
    assertThat(lateResults).isEmpty();
    assertThat(notified).isEmpty();
  }

  @Test
  void oversizedRequestFromStaleOrUnregisteredSessionIsDroppedQuietly() throws Exception {
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    WebSocketSession staleSession = mockSession();
    JsonRpcServer server = serverWithSession(staleSession);
    List<String> notified = new java.util.ArrayList<>();
    server.onNotify((key, request) -> notified.add(request.method()));
    WebSocketSession currentSession = mockSession();
    server.handler().afterConnectionEstablished(currentSession);

    String oversizedNotify =
        codec.encodeRequest(
            JsonRpcRequest.notify("agent.register", Map.of("data", "中".repeat(200))));
    assertThat(JsonRpcMessageLimits.utf8Length(oversizedNotify)).isGreaterThan(LIMIT);
    server.handler().handleMessage(staleSession, new TextMessage(oversizedNotify));
    assertThat(notified).isEmpty();

    WebSocketSession stranger = mockSessionWithKey("agent-unknown");
    String oversizedCall =
        codec.encodeRequest(
            JsonRpcRequest.call("agent.register", Map.of("data", "中".repeat(200)), 3L));
    server.handler().handleMessage(stranger, new TextMessage(oversizedCall));
    assertThat(notified).isEmpty();

    server
        .handler()
        .handleMessage(
            currentSession,
            new TextMessage(
                codec.encodeRequest(JsonRpcRequest.notify("agent.heartbeat", Map.of("ok", true)))));
    assertThat(notified).containsExactly("agent.heartbeat");
  }

  @Test
  void oversizedUnparseableFrameOnlyWarnsAndKeepsWorking() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    List<String> lateResults = new java.util.ArrayList<>();
    server.setLateResultHandler((key, correlation, response) -> lateResults.add(key));
    List<String> notified = new java.util.ArrayList<>();
    server.onNotify((key, request) -> notified.add(request.method()));

    server.handler().handleMessage(session, new TextMessage("garbage".repeat(120)));

    verify(session, never()).sendMessage(any(TextMessage.class));
    assertThat(lateResults).isEmpty();
    assertThat(notified).isEmpty();

    CompletableFuture<JsonRpcResponse> next =
        server.invoke(KEY, "math.add", null, Duration.ofSeconds(5));
    server
        .handler()
        .handleMessage(
            session, new TextMessage(codec.encodeResponse(JsonRpcResponse.success(1L, "ok"))));
    assertThat(next.join().result()).isEqualTo("ok");
  }

  @Test
  void oversizedResponseFailsPendingRemovesCorrelationAndCancelsTimeout() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    List<String> lateResults = new java.util.ArrayList<>();
    server.setLateResultHandler(
        (key, correlation, response) ->
            lateResults.add(
                key
                    + ":"
                    + correlation
                    + ":"
                    + (response.error() != null ? response.error().code() : "success")));

    CompletableFuture<JsonRpcResponse> pending =
        server.invoke(KEY, "math.add", null, Duration.ofMillis(200), "op-1");
    String oversized = codec.encodeResponse(JsonRpcResponse.success(1L, "中".repeat(200)));
    server.handler().handleMessage(session, new TextMessage(oversized));

    assertThatThrownBy(pending::join)
        .satisfies(
            thrown ->
                assertThat(failureCode(thrown).getErrorCode())
                    .isEqualTo(IjsonrpcErrorCode.RESPONSE_TOO_LARGE));

    server
        .handler()
        .handleMessage(
            session, new TextMessage(codec.encodeResponse(JsonRpcResponse.success(1L, "ok"))));
    assertThat(lateResults).containsExactly(KEY + ":null:success");

    Thread.sleep(300);
    assertThat(lateResults).containsExactly(KEY + ":null:success");
  }

  @Test
  void oversizedFramesWithConfusingMembersAreNotMisrouted() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    List<String> lateResults = new java.util.ArrayList<>();
    server.setLateResultHandler(
        (key, correlation, response) ->
            lateResults.add(key + ":" + correlation + ":" + response.id()));
    List<String> notified = new java.util.ArrayList<>();
    server.onNotify((key, request) -> notified.add(request.method()));

    String requestWithResult =
        "{\"jsonrpc\":\"2.0\",\"method\":\"x.y\",\"id\":7,\"result\":\"embedded\",\"params\":{\"data\":\""
            + "中".repeat(200)
            + "\"}}";
    server.handler().handleMessage(session, new TextMessage(requestWithResult));
    assertThat(lateResults).isEmpty();
    ArgumentCaptor<TextMessage> requestError = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(requestError.capture());
    JsonRpcResponse rejected = server.codec().decodeResponse(requestError.getValue().getPayload());
    assertThat(rejected.id()).isEqualTo(7L);
    assertThat(rejected.error().code()).isEqualTo(JsonRpcError.REQUEST_TOO_LARGE);

    String notifyWithError =
        "{\"jsonrpc\":\"2.0\",\"method\":\"agent.register\",\"error\":{\"code\":-1,\"message\":\"x\"},\"params\":{\"data\":\""
            + "中".repeat(200)
            + "\"}}";
    server.handler().handleMessage(session, new TextMessage(notifyWithError));
    assertThat(notified).isEmpty();
    verify(session, times(1)).sendMessage(any(TextMessage.class));

    String frameWithoutMethod =
        "{\"jsonrpc\":\"2.0\",\"params\":{\"data\":\"" + "中".repeat(200) + "\"}}";
    server.handler().handleMessage(session, new TextMessage(frameWithoutMethod));
    assertThat(lateResults).isEmpty();
    verify(session, times(1)).sendMessage(any(TextMessage.class));

    String frameWithoutMethodButWithId =
        "{\"jsonrpc\":\"2.0\",\"id\":9,\"params\":{\"data\":\"" + "中".repeat(200) + "\"}}";
    server.handler().handleMessage(session, new TextMessage(frameWithoutMethodButWithId));
    assertThat(lateResults).isEmpty();
    verify(session, times(1)).sendMessage(any(TextMessage.class));
  }

  @Test
  void invokeSizeUsesLongestIdAndCanInvokeCoversNineteenDigitIds() throws Exception {
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, LIMIT);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    Map<String, Object> params = Map.of("sql", "SELECT 1", "padding", "x".repeat(420));
    long upperBound = server.invokeSize("slot.acquire", params);
    assertThat(upperBound)
        .isEqualTo(
            JsonRpcMessageLimits.utf8Length(
                codec.encodeRequest(JsonRpcRequest.call("slot.acquire", params, Long.MAX_VALUE))))
        .isGreaterThan(
            JsonRpcMessageLimits.utf8Length(
                codec.encodeRequest(JsonRpcRequest.call("slot.acquire", params, 0L))));
    server.shutdown();

    WebSocketSession session = mockSession();
    JsonRpcServer atUpperBound =
        new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, (int) upperBound);
    atUpperBound.handler().afterConnectionEstablished(session);
    assertThat(atUpperBound.canInvoke("slot.acquire", params)).isTrue();
    assertThat(atUpperBound.invoke(KEY, "slot.acquire", params, Duration.ofSeconds(5))).isNotDone();
    verify(session).sendMessage(any(TextMessage.class));
    atUpperBound.shutdown();

    WebSocketSession rejectedSession = mockSession();
    JsonRpcServer belowUpperBound =
        new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, (int) upperBound - 1);
    belowUpperBound.handler().afterConnectionEstablished(rejectedSession);
    assertThat(belowUpperBound.canInvoke("slot.acquire", params)).isFalse();
    belowUpperBound.shutdown();
  }

  @Test
  void canInvokeRemainsSafeAcrossNineToTenAndNineteenDigitIdBoundaries() throws Exception {
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    Map<String, Object> params = Map.of("sql", "x".repeat(434));
    long id9Size =
        JsonRpcMessageLimits.utf8Length(codec.encodeRequest(JsonRpcRequest.call("m", params, 9L)));
    long id10Size =
        JsonRpcMessageLimits.utf8Length(codec.encodeRequest(JsonRpcRequest.call("m", params, 10L)));
    assertThat(id10Size).isEqualTo(id9Size + 1);

    WebSocketSession session = mockSession();
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, (int) id9Size);
    server.handler().afterConnectionEstablished(session);
    assertThat(server.canInvoke("m", params)).as("19 位上界大于当前 9 位 id，保守返回 false").isFalse();
    for (long id = 1; id < 9; id++) {
      server.invoke(KEY, "m", params, Duration.ofSeconds(5));
      server
          .handler()
          .handleMessage(session, new TextMessage("{\"id\":" + id + ",\"result\":null}"));
    }

    assertThat(server.invoke(KEY, "m", params, Duration.ofSeconds(5))).isNotDone();

    assertFailsWithMessageTooLarge(server.invoke(KEY, "m", params, Duration.ofSeconds(5)));
    verify(session, times(9)).sendMessage(any(TextMessage.class));
    server.shutdown();

    long maxIdSize =
        JsonRpcMessageLimits.utf8Length(
            codec.encodeRequest(JsonRpcRequest.call("m", params, Long.MAX_VALUE)));
    assertThat(server.invokeSize("m", params)).isEqualTo(maxIdSize);
  }

  private static void assertFailsWithMessageTooLarge(CompletableFuture<JsonRpcResponse> future) {
    assertThatThrownBy(future::join)
        .satisfies(
            thrown ->
                assertThat(failureCode(thrown).getErrorCode())
                    .isEqualTo(IjsonrpcErrorCode.MESSAGE_TOO_LARGE));
  }

  @Test
  void invokeSizeMeasuresRealCallEncodingAndCanInvokeGuardsTheLimit() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcServer server = serverWithSession(session);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);

    Map<String, Object> small = Map.of("sql", "SELECT 1");
    assertThat(server.invokeSize("slot.acquire", small))
        .isEqualTo(
            JsonRpcMessageLimits.utf8Length(
                codec.encodeRequest(JsonRpcRequest.call("slot.acquire", small, Long.MAX_VALUE))));
    assertThat(server.canInvoke("slot.acquire", small)).isTrue();

    Map<String, Object> huge = Map.of("sql", "中".repeat(300));
    assertThat(server.invokeSize("slot.acquire", huge)).isGreaterThan(LIMIT);
    assertThat(server.canInvoke("slot.acquire", huge)).isFalse();
  }

  @Test
  void oversizedClientInboundNotifyIsDroppedWithoutWriteback() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    String oversized =
        codec.encodeRequest(JsonRpcRequest.notify("agent.notify", Map.of("data", "中".repeat(200))));
    assertThat(JsonRpcMessageLimits.utf8Length(oversized)).isGreaterThan(LIMIT);

    handler.handleTextMessage(session, new TextMessage(oversized));

    verify(session, never()).sendMessage(any(TextMessage.class));

    handler.handleTextMessage(
        session,
        new TextMessage(codec.encodeRequest(JsonRpcRequest.call("echo", Map.of("x", 1), 9))));
    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session, atLeast(1)).sendMessage(sent.capture());
    assertThat(sent.getValue().getPayload()).contains("\"id\":9");
    client.shutdown();
  }

  @Test
  void oversizedCallFromStaleOrClosedSessionGetsNoWriteback() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);
    JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);
    String oversized =
        codec.encodeRequest(JsonRpcRequest.call("slot.exec", Map.of("data", "中".repeat(200)), 42L));

    WebSocketSession stale = mockSession();
    handler.handleTextMessage(stale, new TextMessage(oversized));
    verify(stale, never()).sendMessage(any(TextMessage.class));
    verify(session, never()).sendMessage(any(TextMessage.class));

    when(session.isOpen()).thenReturn(false);
    handler.handleTextMessage(session, new TextMessage(oversized));
    verify(session, never()).sendMessage(any(TextMessage.class));
    client.shutdown();
  }

  @Test
  void oversizedInboundCallWriteFailureOnlyWarnsOnClient() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);

    ArgumentMatcher<TextMessage> errorWriteback =
        message -> message.getPayload().contains("\"id\":42");
    doThrow(new java.io.IOException("closed")).when(session).sendMessage(argThat(errorWriteback));
    String oversized =
        new JsonRpcCodec(JacksonHelper.DEFAULT)
            .encodeRequest(JsonRpcRequest.call("slot.exec", Map.of("data", "中".repeat(200)), 42L));

    Logger clientLogger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> clientLog = capture(clientLogger);
    try {
      assertThatCode(() -> handler.handleTextMessage(session, new TextMessage(oversized)))
          .doesNotThrowAnyException();

      verify(session).sendMessage(argThat(errorWriteback));
      assertThat(
              clientLog.list.stream()
                  .map(ILoggingEvent::getFormattedMessage)
                  .filter(message -> message.contains("error response write failed"))
                  .count())
          .isEqualTo(1);
    } finally {
      clientLogger.detachAppender(clientLog);
      client.shutdown();
    }
  }

  @Test
  void oversizedResponseShapedAndGarbageFramesOnlyWarnOnClient() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);

    handler.handleTextMessage(
        session,
        new TextMessage("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"" + "中".repeat(200) + "\"}"));
    handler.handleTextMessage(session, new TextMessage("garbage".repeat(120)));

    verify(session, never()).sendMessage(any(TextMessage.class));
    client.shutdown();
  }

  @Test
  void clientHandlerRaisesSessionTextBufferToLimit() throws Exception {
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    WebSocketSession session = mock(WebSocketSession.class);
    new JsonRpcClientHandler(client, Runnable::run).afterConnectionEstablished(session);
    verify(session).setTextMessageSizeLimit(client.maxMessageBytes());
    client.shutdown();
  }

  @Test
  void queuedOversizedFrameDoesNotWriteAfterSessionCloses() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    java.util.ArrayDeque<Runnable> queue = new java.util.ArrayDeque<>();
    JsonRpcClientHandler handler = new JsonRpcClientHandler(client, queue::add);
    String oversized =
        new JsonRpcCodec(JacksonHelper.DEFAULT)
            .encodeRequest(JsonRpcRequest.call("slot.exec", Map.of("data", "中".repeat(200)), 42L));

    handler.handleTextMessage(session, new TextMessage(oversized));
    assertThat(queue).hasSize(1);
    when(session.isOpen()).thenReturn(false);
    queue.removeFirst().run();

    verify(session, never()).sendMessage(any(TextMessage.class));
    assertThat(queue).isEmpty();
    client.shutdown();
  }

  @Test
  void executorRejectionNeverEscapesContainerThread() throws Exception {
    JsonRpcClient client = connectedClient(mockSession());
    JsonRpcClientHandler handler =
        new JsonRpcClientHandler(
            client,
            command -> {
              throw new RejectedExecutionException("queue full");
            });
    String oversized =
        new JsonRpcCodec(JacksonHelper.DEFAULT)
            .encodeRequest(JsonRpcRequest.call("slot.exec", Map.of("data", "中".repeat(200)), 42L));

    org.assertj.core.api.Assertions.assertThatCode(
            () -> handler.handleTextMessage(mockSession(), new TextMessage(oversized)))
        .doesNotThrowAnyException();
    client.shutdown();
  }

  @Test
  void briefEscapesAllControlsAndLineSeparatorsAndCapsOutputAtTwoHundred() {
    assertThat(JsonRpcServerHandler.brief("ab\ncd")).isEqualTo("ab\\u000Acd");
    assertThat(JsonRpcServerHandler.brief("ab\rcd")).isEqualTo("ab\\u000Dcd");
    assertThat(JsonRpcServerHandler.brief("a\u0000b\u001Fc\u007Fd\u0085e\u001Bf"))
        .isEqualTo("a\\u0000b\\u001Fc\\u007Fd\\u0085e\\u001Bf");
    assertThat(JsonRpcServerHandler.brief("a\u2028b\u2029c")).isEqualTo("a\\u2028b\\u2029c");
    assertThat(JsonRpcServerHandler.brief("")).isEmpty();
    assertThat(JsonRpcServerHandler.brief(null)).isNull();
    assertThat(JsonRpcServerHandler.brief("x".repeat(300))).hasSize(200);
  }

  @Test
  void summarizeClassifiesExceptionFamiliesWithoutEchoingMessages() {
    assertThat(
            JsonRpcServerHandler.summarize(
                new JsonRpcException(
                    IjsonrpcErrorCode.PROTOCOL_VIOLATION, "secret-detail-should-not-appear")))
        .isEqualTo("JsonRpcException:protocol-error")
        .doesNotContain("secret-detail");
    assertThat(JsonRpcServerHandler.summarize(new java.io.IOException("pipe broken")))
        .isEqualTo("IOException:io-error")
        .doesNotContain("pipe");
    assertThat(JsonRpcServerHandler.summarize(new IllegalArgumentException("bad arg")))
        .isEqualTo("IllegalArgumentException:invalid-input")
        .doesNotContain("bad arg");
    assertThat(JsonRpcServerHandler.summarize(new IllegalStateException("boom")))
        .isEqualTo("IllegalStateException:processing-error")
        .doesNotContain("boom");
  }

  @Test
  void maliciousPayloadTokenNeverAppearsInServerOrClientOversizedLogs() throws Exception {
    String token = "payload-secret-token-DO-NOT-LOG";
    Logger serverLogger = (Logger) LoggerFactory.getLogger(JsonRpcServer.class);
    Logger serverHandlerLogger = (Logger) LoggerFactory.getLogger(JsonRpcServerHandler.class);
    Logger clientLogger = (Logger) LoggerFactory.getLogger(JsonRpcClient.class);
    ListAppender<ILoggingEvent> serverLog = capture(serverLogger);
    ListAppender<ILoggingEvent> serverHandlerLog = capture(serverHandlerLogger);
    ListAppender<ILoggingEvent> clientLog = capture(clientLogger);
    try {
      WebSocketSession session = mockSession();
      JsonRpcServer server = serverWithSession(session);
      server
          .handler()
          .handleMessage(
              session, new TextMessage("{\"token\":\"" + token + "\"" + "x".repeat(LIMIT)));
      server
          .handler()
          .handleMessage(
              session,
              new TextMessage(
                  "{\"method\":\"bad\\u001B\\nmethod\",\"params\":{\"data\":\""
                      + "中".repeat(200)
                      + "\"}}"));

      JsonRpcClient client = connectedClient(mockSession());
      JsonRpcClientHandler handler = new JsonRpcClientHandler(client, Runnable::run);
      handler.handleTextMessage(
          session, new TextMessage("{\"token\":\"" + token + "\"" + "x".repeat(LIMIT)));
      client.shutdown();
      server.shutdown();

      String logs =
          serverLog.list.stream()
                  .map(ILoggingEvent::getFormattedMessage)
                  .reduce("", (a, b) -> a + "\n" + b)
              + serverHandlerLog.list.stream()
                  .map(ILoggingEvent::getFormattedMessage)
                  .reduce("", (a, b) -> a + "\n" + b)
              + "\n"
              + clientLog.list.stream()
                  .map(ILoggingEvent::getFormattedMessage)
                  .reduce("", (a, b) -> a + "\n" + b);
      assertThat(logs).doesNotContain(token);
      assertThat(logs)
          .contains("JsonRpcException:protocol-error")
          .contains("bad\\u001B\\u000Amethod");
    } finally {
      serverLogger.detachAppender(serverLog);
      serverHandlerLogger.detachAppender(serverHandlerLog);
      clientLogger.detachAppender(clientLog);
    }
  }

  private static ListAppender<ILoggingEvent> capture(Logger logger) {
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    return appender;
  }

  @Test
  void utf8LengthCountsMultibyteCharactersAndSurrogatePairs() {
    assertThat(JsonRpcMessageLimits.utf8Length("abc")).isEqualTo(3);
    assertThat(JsonRpcMessageLimits.utf8Length("中文")).isEqualTo(6);
    assertThat(JsonRpcMessageLimits.utf8Length("a€b")).isEqualTo(5);
    assertThat(JsonRpcMessageLimits.utf8Length("a😀b")).isEqualTo(6);
    assertThat(JsonRpcMessageLimits.utf8Length("")).isZero();
  }

  @Test
  void utf8LengthPinsPerCharacterByteCountsIncludingLoneSurrogates() {
    assertThat(JsonRpcMessageLimits.utf8Length("\u00E9")).isEqualTo(2);
    assertThat(JsonRpcMessageLimits.utf8Length("\u07FF")).isEqualTo(2);
    assertThat(JsonRpcMessageLimits.utf8Length("\u0800")).isEqualTo(3);
    assertThat(JsonRpcMessageLimits.utf8Length("\uD800")).isEqualTo(3);
    assertThat(JsonRpcMessageLimits.utf8Length("\uDC00")).isEqualTo(3);
    assertThat(JsonRpcMessageLimits.utf8Length("\uD800a")).isEqualTo(4);
  }

  @Test
  void utf8LengthNeverUndercountsRealEncodingOnRandomText() {
    Random random = new Random(42);
    for (int round = 0; round < 200; round++) {
      int length = random.nextInt(120);
      StringBuilder text = new StringBuilder(length);
      for (int i = 0; i < length; i++) {

        text.append((char) random.nextInt(0x10000));
      }
      String value = text.toString();
      assertThat(JsonRpcMessageLimits.utf8Length(value))
          .as("round %d: %s", round, value)
          .isGreaterThanOrEqualTo(value.getBytes(StandardCharsets.UTF_8).length);
    }
  }
}
