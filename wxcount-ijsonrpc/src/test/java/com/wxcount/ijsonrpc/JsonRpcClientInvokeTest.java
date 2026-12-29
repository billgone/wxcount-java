/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.exception.BadRequestException;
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
      assertThatThrownBy(() -> client.invoke(" ", null, Duration.ofSeconds(1)))
          .isInstanceOf(BadRequestException.class);
      assertThatThrownBy(() -> client.invoke("x.y", null, null))
          .isInstanceOf(BadRequestException.class);
      assertThatThrownBy(() -> client.invoke("x.y", null, Duration.ZERO))
          .isInstanceOf(BadRequestException.class);
      assertThatThrownBy(() -> client.invoke("x.y", null, Duration.ofMillis(-1)))
          .isInstanceOf(BadRequestException.class);
      verify(session, never()).sendMessage(any(TextMessage.class));
    } finally {
      client.shutdown();
    }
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
  void completedInvokeIsNotFailedByItsTimeoutTask() throws Exception {
    WebSocketSession session = mockSession();
    JsonRpcClient client = connectedClient(session);
    try {
      CompletableFuture<JsonRpcResponse> future =
          client.invoke("x.y", null, Duration.ofMillis(100));
      client.handleIncoming(session, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ok\"}");
      assertThat(future.get(1, TimeUnit.SECONDS).result()).isEqualTo("ok");

      Thread.sleep(150);

      assertThat(future).isCompleted();
      assertThat(future.join().result()).isEqualTo("ok");
    } finally {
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
  void responseShapeCheckDistinguishesResponsesRequestsAndMalformedFrames() {
    JsonRpcClient client =
        new JsonRpcClient(JacksonHelper.DEFAULT, new JsonRpcDispatcher(), Runnable::run);
    try {
      assertThat(client.isResponseShaped("{\"id\":1,\"result\":\"ok\"}")).isTrue();
      assertThat(client.isResponseShaped("{\"method\":\"x.y\",\"id\":1}")).isFalse();
      assertThat(client.isResponseShaped("not-json")).isFalse();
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
