/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.json.JacksonHelper;
import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.WebSocketClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JsonRpcClientConnectTest {

  private static final URI URI_ENDPOINT = URI.create("ws://localhost:9090/rpc");
  private static final String AUTH = "Bearer test-token";

  @Test
  void connectSuccessAssignsSessionFiresListenerAndNotifySendsPayload() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    AtomicInteger connected = new AtomicInteger();
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(1, 1),
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    client.onConnected(connected::incrementAndGet);

    client.connect(URI_ENDPOINT, AUTH);

    assertThat(connected.get()).isOne();

    client.notify("agent.register", Map.of("agentId", "a1"));
    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    assertThat(sent.getValue().getPayload())
        .contains("\"method\":\"agent.register\"")
        .contains("\"agentId\":\"a1\"")
        .doesNotContain("\"id\"");

    client.connect(URI_ENDPOINT, AUTH);
    assertThat(wsClient.executeCount.get()).isOne();
  }

  @Test
  void connectionTokenNotifySendsOnCurrentSession() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(1, 1),
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    client.connect(URI_ENDPOINT, AUTH);
    Object token = client.connectionToken();
    assertThat(token).isSameAs(session);

    client.notify(token, "agent.heartbeat", Map.of("healthy", true));

    ArgumentCaptor<TextMessage> sent = ArgumentCaptor.forClass(TextMessage.class);
    verify(session).sendMessage(sent.capture());
    assertThat(sent.getValue().getPayload()).contains("\"method\":\"agent.heartbeat\"");
    client.shutdown();
  }

  @Test
  void connectionTokenNotifyDropsOldTokenAfterReconnect() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession oldSession = mock(WebSocketSession.class);
    when(oldSession.isOpen()).thenReturn(true);
    when(oldSession.getId()).thenReturn("old");
    WebSocketSession newSession = mock(WebSocketSession.class);
    when(newSession.isOpen()).thenReturn(true);
    when(newSession.getId()).thenReturn("new");
    wsClient.enqueue(CompletableFuture.completedFuture(oldSession));
    wsClient.enqueue(CompletableFuture.completedFuture(newSession));
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(1, 1),
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    CountDownLatch reconnected = new CountDownLatch(1);
    AtomicInteger connections = new AtomicInteger();
    client.onConnected(
        () -> {
          if (connections.incrementAndGet() == 2) {
            reconnected.countDown();
          }
        });
    client.connect(URI_ENDPOINT, AUTH);
    Object oldToken = client.connectionToken();

    new JsonRpcClientHandler(client, Runnable::run)
        .afterConnectionClosed(oldSession, CloseStatus.GOING_AWAY);
    assertThat(reconnected.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(client.connectionToken()).isSameAs(newSession);

    client.notify(oldToken, "agent.heartbeat", Map.of("healthy", true));
    client.notify(client.connectionToken(), "agent.heartbeat", Map.of("healthy", true));

    verify(oldSession, never()).sendMessage(any());
    verify(newSession).sendMessage(any());
    client.shutdown();
  }

  @Test
  void connectionTokenNotifyRechecksUnderSendLockAfterSessionReplacement() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession oldSession = mock(WebSocketSession.class);
    when(oldSession.isOpen()).thenReturn(true);
    when(oldSession.getId()).thenReturn("old");
    WebSocketSession newSession = mock(WebSocketSession.class);
    when(newSession.isOpen()).thenReturn(true);
    when(newSession.getId()).thenReturn("new");
    wsClient.enqueue(CompletableFuture.completedFuture(oldSession));
    wsClient.enqueue(CompletableFuture.completedFuture(newSession));
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(1, 1),
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    CountDownLatch reconnected = new CountDownLatch(1);
    AtomicInteger connections = new AtomicInteger();
    client.onConnected(
        () -> {
          if (connections.incrementAndGet() == 2) {
            reconnected.countDown();
          }
        });
    client.connect(URI_ENDPOINT, AUTH);
    Object oldToken = client.connectionToken();
    ReentrantLock sendLock = (ReentrantLock) ReflectionTestUtils.getField(client, "sendLock");
    assertThat(sendLock).isNotNull();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    sendLock.lock();
    Thread notifier =
        new Thread(
            () -> {
              try {
                client.notify(oldToken, "agent.heartbeat", Map.of("healthy", true));
              } catch (Throwable e) {
                failure.set(e);
              }
            },
            "token-notify-test");
    try {
      notifier.start();
      awaitWaitingOnLock(notifier);
      new JsonRpcClientHandler(client, Runnable::run)
          .afterConnectionClosed(oldSession, CloseStatus.GOING_AWAY);
      assertThat(reconnected.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(client.connectionToken()).isSameAs(newSession);
    } finally {
      sendLock.unlock();
    }
    notifier.join(5_000);
    assertThat(notifier.isAlive()).isFalse();
    assertThat(failure.get()).isNull();
    verify(oldSession, never()).sendMessage(any());
    verify(newSession, never()).sendMessage(any());
    client.shutdown();
  }

  private static void awaitWaitingOnLock(Thread thread) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (thread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    assertThat(thread.getState()).as("notify 已进入发送锁等待").isEqualTo(Thread.State.WAITING);
  }

  @Test
  void retriesInBackgroundUntilConnectedAndResetsAttemptOnSuccess() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession first = mock(WebSocketSession.class);
    when(first.isOpen()).thenReturn(true);
    WebSocketSession second = mock(WebSocketSession.class);
    when(second.isOpen()).thenReturn(true);
    wsClient.enqueue(failed());
    wsClient.enqueue(failed());
    wsClient.enqueue(CompletableFuture.completedFuture(first));
    wsClient.enqueue(failed());
    wsClient.enqueue(CompletableFuture.completedFuture(second));
    ReconnectPolicy policy = mock(ReconnectPolicy.class);
    when(policy.backoffFor(anyInt())).thenReturn(1L);
    AtomicInteger connected = new AtomicInteger();
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            policy,
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    client.onConnected(connected::incrementAndGet);

    client.connect(URI_ENDPOINT, AUTH);
    wsClient.awaitExecute(3);

    long deadline = System.currentTimeMillis() + 5_000;
    while (connected.get() < 1 && System.currentTimeMillis() < deadline) {
      Thread.sleep(5);
    }
    assertThat(connected.get()).as("third handshake adopted, onConnected fired once").isOne();

    when(first.isOpen()).thenReturn(false);
    client.connect(URI_ENDPOINT, AUTH);
    wsClient.awaitExecute(5);
    verify(policy, times(2)).backoffFor(1);
    verify(policy, times(1)).backoffFor(2);
    verify(policy, never()).backoffFor(3);
  }

  @Test
  void concurrentConnectIsSkippedWhileHandshakeInFlight() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    CompletableFuture<WebSocketSession> hanging = wsClient.enqueue(new CompletableFuture<>());
    AtomicInteger connected = new AtomicInteger();
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(1, 1),
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    client.onConnected(connected::incrementAndGet);
    AtomicReference<Throwable> connectorError = new AtomicReference<>();
    Thread connector =
        new Thread(
            () -> {
              try {
                client.connect(URI_ENDPOINT, AUTH);
              } catch (Throwable t) {
                connectorError.set(t);
              }
            });
    connector.start();
    wsClient.awaitExecute(1);

    client.connect(URI_ENDPOINT, AUTH);
    assertThat(wsClient.executeCount.get()).isOne();

    WebSocketSession established = mock(WebSocketSession.class);
    when(established.isOpen()).thenReturn(true);
    hanging.complete(established);
    connector.join(2_000);
    assertThat(connectorError.get()).isNull();
    assertThat(connected.get()).isOne();
  }

  @Test
  void successfulConnectCancelsPendingReconnect() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    wsClient.enqueue(failed());
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    ReconnectPolicy policy = mock(ReconnectPolicy.class);
    when(policy.backoffFor(anyInt())).thenReturn(400L);
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            policy,
            PingPolicy.DEFAULT,
            wsClient,
            10_000);

    client.connect(URI_ENDPOINT, AUTH);
    client.connect(URI_ENDPOINT, AUTH);
    assertThat(wsClient.executeCount.get()).isEqualTo(2);

    when(session.isOpen()).thenReturn(false);
    Thread.sleep(700);
    assertThat(wsClient.executeCount.get()).isEqualTo(2);
  }

  @Test
  void handshakeTimeoutCancelsInFlightHandshakeAndSchedulesRetry() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    CompletableFuture<WebSocketSession> hanging = wsClient.enqueue(new CompletableFuture<>());
    ReconnectPolicy policy = mock(ReconnectPolicy.class);

    when(policy.backoffFor(anyInt())).thenReturn(60_000L);
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            policy,
            PingPolicy.DEFAULT,
            wsClient,
            50);

    client.connect(URI_ENDPOINT, AUTH);

    assertThat(hanging.isCancelled()).isTrue();
    verify(policy).backoffFor(1);
  }

  @Test
  void connectInterruptCancelsInFlightHandshakeAndSchedulesRetry() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    CompletableFuture<WebSocketSession> hanging = wsClient.enqueue(new CompletableFuture<>());
    ReconnectPolicy policy = mock(ReconnectPolicy.class);
    when(policy.backoffFor(anyInt())).thenReturn(60_000L);
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            policy,
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    Thread connector = new Thread(() -> client.connect(URI_ENDPOINT, AUTH));
    connector.start();
    wsClient.awaitExecute(1);

    connector.interrupt();
    connector.join(2_000);
    assertThat(connector.isInterrupted()).isTrue();
    assertThat(hanging.isCancelled()).isTrue();
    verify(policy).backoffFor(1);
  }

  @Test
  void notifySendFailureIsWarnedNotThrown() throws Exception {
    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    doThrow(new IOException("connection closed")).when(session).sendMessage(any());
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            new ReconnectPolicy(1, 1),
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    client.connect(URI_ENDPOINT, AUTH);

    assertThatCode(() -> client.notify("agent.register", null)).doesNotThrowAnyException();
    verify(session).sendMessage(any());
  }

  @Test
  void reconnectTaskUsesLatestTargetInsteadOfCapturedUri() throws Exception {

    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    URI targetA = URI.create("ws://localhost:9090/a");
    URI targetB = URI.create("ws://localhost:9090/b");
    String authA = "Bearer token-a";
    String authB = "Bearer token-b";
    CompletableFuture<WebSocketSession> hangingA = wsClient.enqueue(new CompletableFuture<>());
    WebSocketSession sessionB = mock(WebSocketSession.class);
    when(sessionB.isOpen()).thenReturn(true);
    wsClient.enqueue(CompletableFuture.completedFuture(sessionB));
    ReconnectPolicy policy = mock(ReconnectPolicy.class);
    when(policy.backoffFor(anyInt())).thenReturn(1L);
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            policy,
            PingPolicy.DEFAULT,
            wsClient,
            10_000);

    Thread connector =
        new Thread(
            () -> {
              try {
                client.connect(targetA, authA);
              } catch (Throwable ignored) {

              }
            });
    connector.start();
    wsClient.awaitExecute(1);

    client.connect(targetB, authB);
    assertThat(wsClient.executeCount.get()).as("concurrent connect defers to in-flight A").isOne();

    hangingA.completeExceptionally(new IOException("refused"));
    connector.join(2_000);
    wsClient.awaitExecute(2);
    assertThat(wsClient.executedUris).containsExactly(targetA, targetB);
    assertThat(wsClient.executedAuthorizations).containsExactly(authA, authB);
    client.shutdown();
  }

  @Test
  void onConnectedListenerExceptionKeepsHealthyConnectionWithoutReconnect() throws Exception {

    ScriptedWebSocketClient wsClient = new ScriptedWebSocketClient();
    WebSocketSession session = mock(WebSocketSession.class);
    when(session.isOpen()).thenReturn(true);
    wsClient.enqueue(CompletableFuture.completedFuture(session));
    ReconnectPolicy policy = mock(ReconnectPolicy.class);
    when(policy.backoffFor(anyInt())).thenReturn(1L);
    JsonRpcClient client =
        new JsonRpcClient(
            JacksonHelper.DEFAULT,
            new JsonRpcDispatcher(),
            Runnable::run,
            policy,
            PingPolicy.DEFAULT,
            wsClient,
            10_000);
    client.onConnected(
        () -> {
          throw new IllegalStateException("host callback bug");
        });

    client.connect(URI_ENDPOINT, AUTH);

    verify(policy, never()).backoffFor(anyInt());
    assertThat(wsClient.executeCount.get()).isOne();

    client.notify("probe.method", null);
    verify(session).sendMessage(any());
    client.shutdown();
  }

  private static CompletableFuture<WebSocketSession> failed() {
    return ScriptedWebSocketClient.failedFuture();
  }
}
