/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.exception.BadRequestException;
import com.wxcount.common.json.JacksonHelper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JsonRpcMessageSizeTest {

  private static final String KEY = "agent-1";
  private static final Duration SILENCE = Duration.ofSeconds(30);
  private static final int LIMIT = 512;

  private static WebSocketSession mockSession() {
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    when(session.getId()).thenReturn("sess-1");
    Map<String, Object> attributes = new HashMap<>();
    attributes.put(JsonRpcServerHandler.ATTR_CONNECTION_KEY, KEY);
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
    int tooSmall = JsonRpcMessageLimits.MIN_MAX_MESSAGE_BYTES - 1;
    assertThatThrownBy(() -> new JsonRpcServer(JacksonHelper.DEFAULT, SILENCE, tooSmall))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("maxMessageBytes must be at least");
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
        .hasMessageContaining("maxMessageBytes must be at least");
  }

  @Test
  void defaultLimitIsEightMebibytesOnBothEnds() {

    assertThat(JsonRpcMessageLimits.DEFAULT_MAX_MESSAGE_BYTES).isEqualTo(8 * 1024 * 1024);
    JsonRpcServer server = new JsonRpcServer(JacksonHelper.DEFAULT);
    WebSocketSession session = mockSession();
    server.handler().afterConnectionEstablished(session);
    verify(session).setTextMessageSizeLimit(8 * 1024 * 1024);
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
  void utf8LengthCountsMultibyteCharactersAndSurrogatePairs() {
    assertThat(JsonRpcMessageLimits.utf8Length("abc")).isEqualTo(3);
    assertThat(JsonRpcMessageLimits.utf8Length("中文")).isEqualTo(6);
    assertThat(JsonRpcMessageLimits.utf8Length("a€b")).isEqualTo(5);
    assertThat(JsonRpcMessageLimits.utf8Length("a😀b")).isEqualTo(6);
    assertThat(JsonRpcMessageLimits.utf8Length("")).isZero();
  }
}
