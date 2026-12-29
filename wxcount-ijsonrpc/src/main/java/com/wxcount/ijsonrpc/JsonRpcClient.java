/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.BadRequestException;
import com.wxcount.common.exception.InternalErrorException;
import com.wxcount.common.json.Jackson;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.WebSocketClient;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import tools.jackson.databind.JsonNode;

@SuppressWarnings("PMD.CouplingBetweenObjects")
@Slf4j
public class JsonRpcClient {

  static final long DEFAULT_CONNECT_TIMEOUT_MS = 10_000;

  private final JsonRpcCodec codec;
  private final JsonRpcDispatcher dispatcher;
  private final Executor executor;
  private final ReconnectPolicy reconnectPolicy;
  private final PingPolicy pingPolicy;
  private final int maxMessageBytes;
  private final WebSocketClient webSocketClient;
  private final long connectTimeoutMs;
  private final ScheduledExecutorService scheduler;
  private final AtomicBoolean connectInFlight = new AtomicBoolean();
  private final AtomicInteger reconnectAttempt = new AtomicInteger();
  private final AtomicLong idSequence = new AtomicLong();
  private final PendingRequests pending = new PendingRequests();
  private final AtomicBoolean stopped = new AtomicBoolean();
  private final ReentrantLock sessionLock = new ReentrantLock();

  private final ReentrantLock sendLock = new ReentrantLock();

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile Consumer<String> ackListener;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile Runnable connectedListener;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile Runnable disconnectedListener;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile WebSocketSession session;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile ScheduledFuture<?> reconnectTask;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile ScheduledFuture<?> pingTask;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile long lastPongAt;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile URI lastUri;

  @SuppressWarnings("PMD.AvoidUsingVolatile")
  private volatile String lastAuthorizationHeader;

  public JsonRpcClient(Jackson jackson, JsonRpcDispatcher dispatcher, Executor executor) {
    this(jackson, dispatcher, executor, ReconnectPolicy.DEFAULT);
  }

  public JsonRpcClient(
      Jackson jackson, JsonRpcDispatcher dispatcher, Executor executor, ReconnectPolicy policy) {
    this(jackson, dispatcher, executor, policy, PingPolicy.DEFAULT);
  }

  public JsonRpcClient(
      Jackson jackson,
      JsonRpcDispatcher dispatcher,
      Executor executor,
      ReconnectPolicy policy,
      PingPolicy pingPolicy) {
    this(
        jackson,
        dispatcher,
        executor,
        policy,
        pingPolicy,
        JsonRpcMessageLimits.DEFAULT_MAX_MESSAGE_BYTES,
        new StandardWebSocketClient(),
        DEFAULT_CONNECT_TIMEOUT_MS);
  }

  public JsonRpcClient(
      Jackson jackson,
      JsonRpcDispatcher dispatcher,
      Executor executor,
      ReconnectPolicy policy,
      PingPolicy pingPolicy,
      int maxMessageBytes) {
    this(
        jackson,
        dispatcher,
        executor,
        policy,
        pingPolicy,
        maxMessageBytes,
        new StandardWebSocketClient(),
        DEFAULT_CONNECT_TIMEOUT_MS);
  }

  JsonRpcClient(
      Jackson jackson,
      JsonRpcDispatcher dispatcher,
      Executor executor,
      ReconnectPolicy policy,
      PingPolicy pingPolicy,
      WebSocketClient webSocketClient,
      long connectTimeoutMs) {
    this(
        jackson,
        dispatcher,
        executor,
        policy,
        pingPolicy,
        JsonRpcMessageLimits.DEFAULT_MAX_MESSAGE_BYTES,
        webSocketClient,
        connectTimeoutMs);
  }

  JsonRpcClient(
      Jackson jackson,
      JsonRpcDispatcher dispatcher,
      Executor executor,
      ReconnectPolicy policy,
      PingPolicy pingPolicy,
      int maxMessageBytes,
      WebSocketClient webSocketClient,
      long connectTimeoutMs) {
    if (maxMessageBytes < JsonRpcMessageLimits.LOWEST_ALLOWED_MAX_MESSAGE_BYTES
        || maxMessageBytes > JsonRpcMessageLimits.HIGHEST_ALLOWED_MAX_MESSAGE_BYTES) {
      throw new BadRequestException(
          SystemErrorCode.INVALID_ARGUMENT,
          "maxMessageBytes must be between "
              + JsonRpcMessageLimits.LOWEST_ALLOWED_MAX_MESSAGE_BYTES
              + " and "
              + JsonRpcMessageLimits.HIGHEST_ALLOWED_MAX_MESSAGE_BYTES
              + ": "
              + maxMessageBytes);
    }
    this.codec = new JsonRpcCodec(jackson);
    this.dispatcher = dispatcher;
    this.executor = executor;
    this.reconnectPolicy = policy;
    this.pingPolicy = pingPolicy;
    this.maxMessageBytes = maxMessageBytes;
    this.webSocketClient = webSocketClient;
    this.connectTimeoutMs = connectTimeoutMs;
    this.scheduler =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "ijsonrpc-client-scheduler");
              t.setDaemon(true);
              return t;
            });
  }

  public int maxMessageBytes() {
    return maxMessageBytes;
  }

  JsonRpcCodec codec() {
    return codec;
  }

  public void onAck(Consumer<String> listener) {
    this.ackListener = listener;
  }

  public void onConnected(Runnable listener) {
    this.connectedListener = listener;
  }

  public void onDisconnected(Runnable listener) {
    this.disconnectedListener = listener;
  }

  @SuppressWarnings("PMD.CloseResource")
  public void disconnect() {
    WebSocketSession current = this.session;
    if (current == null) {
      return;
    }
    log.info(
        "[ijsonrpc-client] disconnect requested, closing session, sessionId={}", current.getId());
    closeQuietly(current);
    handleDisconnect(current);
  }

  public void connect(URI uri, String authorizationHeader) {
    if (stopped.get()) {
      throw new InternalErrorException(
          SystemErrorCode.ILLEGAL_STATE,
          "client already shut down: clientState=STOPPED; create a new JsonRpcClient before connecting");
    }
    this.lastUri = uri;
    this.lastAuthorizationHeader = authorizationHeader;
    if (!connectInFlight.compareAndSet(false, true)) {
      if (log.isDebugEnabled()) {
        log.debug("[ijsonrpc-client] connect already in flight, skip, uri={}", uri);
      }
      return;
    }

    boolean casReleased = false;
    try {
      casReleased = establish(uri, authorizationHeader);
    } finally {
      if (!casReleased) {
        connectInFlight.set(false);
      }
    }
  }

  @SuppressWarnings("PMD.CloseResource")
  private boolean establish(URI uri, String authorizationHeader) {
    if (isConnected()) {

      if (log.isDebugEnabled()) {
        log.debug("[ijsonrpc-client] already connected, skip connect, uri={}", uri);
      }
      return false;
    }
    try {
      WebSocketSession established = awaitHandshake(executeHandshake(uri, authorizationHeader));
      return adoptEstablished(established, uri);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log.warn("[ijsonrpc-client] connect interrupted, will retry, uri={}", uri);
    } catch (TimeoutException e) {
      log.warn(
          "[ijsonrpc-client] handshake timeout ({}ms), will retry, uri={}", connectTimeoutMs, uri);
    } catch (Exception e) {

      log.warn("[ijsonrpc-client] connect failed, will retry, uri={}, err={}", uri, e);
    }
    scheduleReconnectAfterReleasingCas();
    return true;
  }

  private boolean isConnected() {
    WebSocketSession current = this.session;
    return current != null && current.isOpen();
  }

  private CompletableFuture<WebSocketSession> executeHandshake(
      URI uri, String authorizationHeader) {
    WebSocketHttpHeaders headers = new WebSocketHttpHeaders();
    headers.add("Authorization", authorizationHeader);
    JsonRpcClientHandler handler = new JsonRpcClientHandler(this, executor);
    return webSocketClient.execute(handler, headers, uri);
  }

  private WebSocketSession awaitHandshake(CompletableFuture<WebSocketSession> handshake)
      throws InterruptedException, TimeoutException, ExecutionException {
    try {
      return handshake.get(connectTimeoutMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException | TimeoutException e) {
      handshake.cancel(true);
      throw e;
    }
  }

  @SuppressWarnings("PMD.CloseResource")
  private boolean adoptEstablished(WebSocketSession established, URI uri) {
    boolean stoppedNow;
    boolean sessionAlreadyClosed;
    sessionLock.lock();
    try {

      stoppedNow = stopped.get();
      sessionAlreadyClosed = !stoppedNow && !established.isOpen();
      if (!stoppedNow && !sessionAlreadyClosed) {
        if (this.session != null) {

          failInflightOfSupersededSession();

          stoppedNow = stopped.get();
        }
        if (!stoppedNow) {
          this.session = established;

          reconnectAttempt.set(0);
          cancelPendingReconnect();
        }
      }
    } finally {
      sessionLock.unlock();
    }
    if (stoppedNow) {
      log.info("[ijsonrpc-client] handshake completed after shutdown, discarding, uri={}", uri);
      closeQuietly(established);
      return false;
    }
    if (sessionAlreadyClosed) {
      log.info(
          "[ijsonrpc-client] handshake completed but session already closed, will retry, uri={}",
          uri);
      scheduleReconnectAfterReleasingCas();
      return true;
    }
    this.lastPongAt = System.nanoTime();
    startPingLoop();
    log.info("[ijsonrpc-client] connected, uri={}", uri);

    connectInFlight.set(false);
    Runnable listener = connectedListener;
    if (listener != null) {
      try {
        listener.run();
      } catch (RuntimeException e) {

        log.warn("[ijsonrpc-client] onConnected listener threw, connection kept, err={}", e);
      }
    }
    return true;
  }

  @SuppressWarnings("PMD.NullAssignment")
  private void failInflightOfSupersededSession() {
    this.session = null;
    pending.failAll(new JsonRpcException(IjsonrpcErrorCode.CONNECTION_FAILED, "superseded"));
  }

  private void scheduleReconnectAfterReleasingCas() {
    connectInFlight.set(false);
    scheduleReconnect();
  }

  @SuppressWarnings({"PMD.CloseResource", "PMD.NullAssignment"})
  public void shutdown() {
    if (!stopped.compareAndSet(false, true)) {
      return;
    }
    ScheduledFuture<?> ping = this.pingTask;
    if (ping != null) {
      ping.cancel(false);
    }
    cancelPendingReconnect();
    WebSocketSession current;
    sessionLock.lock();
    try {
      current = this.session;
      this.session = null;
      pending.failAll(
          new JsonRpcException(IjsonrpcErrorCode.CONNECTION_FAILED, "client shut down"));
    } finally {
      sessionLock.unlock();
    }
    if (current != null) {
      log.info("[ijsonrpc-client] shutting down, closing session, sessionId={}", current.getId());
      closeQuietly(current);
    }
    scheduler.shutdownNow();
    log.info("[ijsonrpc-client] client shut down");
  }

  void handleConnectionClosed(WebSocketSession closedSession, CloseStatus status) {
    log.info(
        "[ijsonrpc-client] connection closed, status={}, sessionId={}",
        status,
        closedSession.getId());
    handleDisconnect(closedSession);
  }

  void handleTransportError(WebSocketSession erroredSession, Throwable error) {
    log.warn(
        "[ijsonrpc-client] transport error, sessionId={}, err={}", erroredSession.getId(), error);
    handleDisconnect(erroredSession);
  }

  @SuppressWarnings({"PMD.CompareObjectsWithEquals", "PMD.NullAssignment"})
  private void handleDisconnect(WebSocketSession deadSession) {
    sessionLock.lock();
    try {
      if (this.session != deadSession) {
        if (log.isDebugEnabled()) {
          log.debug(
              "[ijsonrpc-client] disconnect of superseded/unadopted session ignored, sessionId={}",
              deadSession.getId());
        }
        return;
      }
      this.session = null;
      pending.failAll(new JsonRpcException(IjsonrpcErrorCode.CONNECTION_FAILED, "disconnected"));
      notifyDisconnected();
    } finally {
      sessionLock.unlock();
    }
    URI uri = this.lastUri;
    log.info("[ijsonrpc-client] connection lost, reconnect scheduled, uri={}", uri);
    scheduleReconnect();
  }

  private void notifyDisconnected() {
    Runnable listener = disconnectedListener;
    if (listener == null) {
      return;
    }
    try {
      listener.run();
    } catch (RuntimeException e) {
      log.warn("[ijsonrpc-client] onDisconnected listener threw, err={}", e);
    }
  }

  private void cancelPendingReconnect() {
    ScheduledFuture<?> pending = this.reconnectTask;
    if (pending != null) {

      pending.cancel(false);
      if (log.isDebugEnabled()) {
        log.debug("[ijsonrpc-client] pending reconnect task cancelled (connected)");
      }
    }
  }

  private void scheduleReconnect() {
    if (stopped.get()) {
      if (log.isDebugEnabled()) {
        log.debug("[ijsonrpc-client] reconnect not scheduled (client shut down)");
      }
      return;
    }
    int attempt = reconnectAttempt.incrementAndGet();
    long backoffMs = reconnectPolicy.backoffFor(attempt);
    ScheduledFuture<?> stale = this.reconnectTask;
    if (stale != null) {
      stale.cancel(false);
    }
    log.info("[ijsonrpc-client] reconnect scheduled, attempt={}, backoffMs={}", attempt, backoffMs);
    this.reconnectTask =
        scheduler.schedule(
            () -> connect(this.lastUri, this.lastAuthorizationHeader),
            backoffMs,
            TimeUnit.MILLISECONDS);
  }

  private void startPingLoop() {
    if (this.pingTask != null) {
      return;
    }
    try {
      this.pingTask =
          scheduler.scheduleWithFixedDelay(
              this::pingTick,
              pingPolicy.pingIntervalMs(),
              pingPolicy.pingIntervalMs(),
              TimeUnit.MILLISECONDS);
      log.info(
          "[ijsonrpc-client] ping loop started, intervalMs={}, pongTimeoutMs={}",
          pingPolicy.pingIntervalMs(),
          pingPolicy.pongTimeoutMs());
    } catch (RejectedExecutionException e) {

      if (log.isDebugEnabled()) {
        log.debug("[ijsonrpc-client] ping loop not started (scheduler stopped)");
      }
    }
  }

  @SuppressWarnings("PMD.CloseResource")
  private void pingTick() {
    if (stopped.get()) {
      return;
    }
    WebSocketSession current = this.session;
    if (current == null) {
      return;
    }
    if (!current.isOpen()) {

      log.info(
          "[ijsonrpc-client] adopted session is closed, finalizing as disconnect, sessionId={}",
          current.getId());
      handleDisconnect(current);
      return;
    }
    long silentNanos = System.nanoTime() - lastPongAt;
    if (silentNanos > TimeUnit.MILLISECONDS.toNanos(pingPolicy.pongTimeoutMs())) {
      log.warn(
          "[ijsonrpc-client] pong timeout ({}ms without pong), closing dead session and reconnecting, sessionId={}",
          TimeUnit.NANOSECONDS.toMillis(silentNanos),
          current.getId());
      closeQuietly(current);
      handleDisconnect(current);
      return;
    }
    notify("_ping", null);
  }

  @SuppressWarnings("PMD.CloseResource")
  private void closeQuietly(WebSocketSession current) {
    try {
      current.close(CloseStatus.GOING_AWAY);
    } catch (Exception e) {
      log.warn("[ijsonrpc-client] session close failed, sessionId={}, err={}", current.getId(), e);
    }
  }

  @SuppressWarnings("PMD.CloseResource")
  public CompletableFuture<JsonRpcResponse> invoke(String method, Object params, Duration timeout) {
    if (stopped.get()) {
      throw new InternalErrorException(
          SystemErrorCode.ILLEGAL_STATE,
          "client already shut down: clientState=STOPPED; create a new JsonRpcClient before invoking");
    }
    if (method == null || method.isBlank()) {
      throw new BadRequestException(
          SystemErrorCode.INVALID_ARGUMENT,
          "method must not be blank: method=" + method + "; provide a non-blank method name");
    }
    if (timeout == null || timeout.isZero() || timeout.isNegative()) {
      throw new BadRequestException(
          SystemErrorCode.INVALID_ARGUMENT,
          "timeout must be positive: timeout=" + timeout + "; provide a positive timeout");
    }
    WebSocketSession current = this.session;
    if (current == null || !current.isOpen()) {
      return CompletableFuture.failedFuture(
          new JsonRpcException(IjsonrpcErrorCode.NO_CONNECTION, "no connection"));
    }
    long id = idSequence.incrementAndGet();
    String payload;
    try {
      payload = codec.encodeRequest(JsonRpcRequest.call(method, params, id));
      JsonRpcMessageLimits.requireWithin(payload, maxMessageBytes, "method=" + method);
    } catch (JsonRpcException tooLarge) {
      return CompletableFuture.failedFuture(tooLarge);
    }
    CompletableFuture<JsonRpcResponse> future = pending.register(id);
    ScheduledFuture<?> timeoutTask;
    try {
      timeoutTask =
          scheduler.schedule(
              () -> {
                boolean failed =
                    pending.fail(
                        id,
                        new JsonRpcException(
                            IjsonrpcErrorCode.INVOKE_TIMEOUT, "invoke timeout: " + method));
                if (failed) {
                  log.warn(
                      "[ijsonrpc-client] invoke timeout, method={}, id={}, sessionId={}",
                      method,
                      id,
                      current.getId());
                }
              },
              timeout.toMillis(),
              TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      JsonRpcException failure =
          new JsonRpcException(
              IjsonrpcErrorCode.CONNECTION_FAILED, "scheduler rejected invoke: " + method, e);
      pending.fail(id, failure);
      log.warn(
          "[ijsonrpc-client] invoke timeout scheduling failed, method={}, id={}, sessionId={}",
          method,
          id,
          current.getId());
      return future;
    }
    future.whenComplete((response, error) -> timeoutTask.cancel(false));
    sendLock.lock();
    try {
      current.sendMessage(new TextMessage(payload));
    } catch (Exception e) {
      pending.fail(id, new JsonRpcException(IjsonrpcErrorCode.CONNECTION_FAILED, "send failed", e));
      log.warn(
          "[ijsonrpc-client] invoke send failed, method={}, id={}, sessionId={}, err={}",
          method,
          id,
          current.getId(),
          e);
    } finally {
      sendLock.unlock();
    }
    return future;
  }

  public long notifySize(String method, Object params) {
    return JsonRpcMessageLimits.utf8Length(
        codec.encodeRequest(JsonRpcRequest.notify(method, params)));
  }

  public boolean canNotify(String method, Object params) {
    return notifySize(method, params) <= maxMessageBytes;
  }

  public Object connectionToken() {
    return this.session;
  }

  public void notify(String method, Object params) {
    notify(this.session, method, params);
  }

  @SuppressWarnings({"PMD.CloseResource", "PMD.CompareObjectsWithEquals"})
  public void notify(Object expectedToken, String method, Object params) {
    WebSocketSession current = this.session;
    if (current == null || !current.isOpen()) {
      log.warn("[ijsonrpc-client] notify dropped (not connected), method={}", method);
      return;
    }
    String payload = codec.encodeRequest(JsonRpcRequest.notify(method, params));
    if (JsonRpcMessageLimits.exceeds(payload, maxMessageBytes)) {

      log.warn(
          "[ijsonrpc-client] notify dropped (message too large), method={}, bytes={}, limit={}",
          method,
          JsonRpcMessageLimits.utf8Length(payload),
          maxMessageBytes);
      return;
    }
    sendLock.lock();
    try {
      if (current != expectedToken || this.session != expectedToken || !current.isOpen()) {
        log.warn(
            "[ijsonrpc-client] token notify dropped (connection changed), method={}, sessionId={}",
            method,
            current.getId());
        return;
      }
      current.sendMessage(new TextMessage(payload));
    } catch (Exception e) {
      log.warn("[ijsonrpc-client] notify send failed, method={}, err={}", method, e);
    } finally {
      sendLock.unlock();
    }
  }

  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  void handleOversizedInbound(
      WebSocketSession session, String payload, JsonRpcCodec.OversizedHeader header) {
    long bytes = JsonRpcMessageLimits.utf8Length(payload);
    try {
      if (header.response()) {
        Long id = header.id();
        JsonRpcException failure =
            new JsonRpcException(
                IjsonrpcErrorCode.RESPONSE_TOO_LARGE,
                "inbound response too large: bytes=" + bytes + ", limit=" + maxMessageBytes,
                bytes,
                maxMessageBytes);
        if (session == this.session && id != null && pending.fail(id, failure)) {
          log.warn(
              "[ijsonrpc-client] oversized response failed pending, sessionId={}, id={}, bytes={}, limit={}",
              session.getId(),
              id,
              bytes,
              maxMessageBytes);
          return;
        }
        log.warn(
            "[ijsonrpc-client] oversized response-shaped frame dropped, sessionId={}, id={}, bytes={}, limit={}",
            session.getId(),
            id,
            bytes,
            maxMessageBytes);
        return;
      }
      if (header.isGarbage()) {

        log.warn(
            "[ijsonrpc-client] oversized inbound frame dropped (neither request nor response), sessionId={}, id={}, bytes={}, limit={}",
            session.getId(),
            header.id(),
            bytes,
            maxMessageBytes);
        return;
      }
      String method = header.method();
      Long id = header.id();
      if (id == null) {
        log.warn(
            "[ijsonrpc-client] oversized inbound notify dropped, method={}, bytes={}, limit={}",
            JsonRpcServerHandler.brief(method),
            bytes,
            maxMessageBytes);
        return;
      }
      if (session != this.session || !session.isOpen()) {
        log.warn(
            "[ijsonrpc-client] oversized inbound call dropped (stale/closed session), method={}, id={}, bytes={}, limit={}",
            JsonRpcServerHandler.brief(method),
            id,
            bytes,
            maxMessageBytes);
        return;
      }
      String errorPayload =
          codec.encodeResponse(
              JsonRpcResponse.failure(id, JsonRpcError.requestTooLarge(bytes, maxMessageBytes)));
      sendLock.lock();
      try {
        session.sendMessage(new TextMessage(errorPayload));
        log.warn(
            "[ijsonrpc-client] oversized inbound call rejected, method={}, id={}, bytes={}, limit={}",
            JsonRpcServerHandler.brief(method),
            id,
            bytes,
            maxMessageBytes);
      } finally {
        sendLock.unlock();
      }
    } catch (Exception e) {
      log.warn(
          "[ijsonrpc-client] oversized inbound frame dropped (error response write failed), bytes={}, limit={}, err={}",
          bytes,
          maxMessageBytes,
          JsonRpcServerHandler.summarize(e));
    }
  }

  void warnUnparseableOversized(String payload, Exception cause) {
    log.warn(
        "[ijsonrpc-client] oversized inbound frame dropped (unparseable), bytes={}, limit={}, err={}",
        JsonRpcMessageLimits.utf8Length(payload),
        maxMessageBytes,
        JsonRpcServerHandler.summarize(cause));
  }

  void handleIncoming(WebSocketSession session, String payload) {
    JsonNode frame;
    try {
      frame = codec.readTree(payload);
    } catch (Exception unparseable) {
      warnInboundFailure(payload.length(), unparseable);
      return;
    }
    handleIncoming(session, payload.length(), frame);
  }

  void handleIncoming(WebSocketSession session, int payloadLength, JsonNode frame) {
    try {
      if (codec.isResponse(frame)) {
        handleResponse(session, frame);
        return;
      }
      JsonRpcRequest request = codec.decodeRequest(frame);
      if (request.isNotification()) {
        handleNotify(session, request);
      } else {
        handleCall(session, request);
      }
    } catch (Exception e) {
      warnInboundFailure(payloadLength, e);
    }
  }

  void warnInboundFailure(int payloadLength, Exception cause) {
    log.warn(
        "[ijsonrpc-client] inbound message failed, length={}, err={}",
        payloadLength,
        JsonRpcServerHandler.summarize(cause));
  }

  @SuppressWarnings({"PMD.CompareObjectsWithEquals", "PMD.CloseResource"})
  private void handleResponse(WebSocketSession session, JsonNode frame) {
    if (session != this.session) {
      log.warn("[ijsonrpc-client] stale response ignored, sessionId={}", session.getId());
      return;
    }
    JsonRpcResponse response = codec.decodeResponse(frame);
    if (!pending.complete(response)) {
      log.warn(
          "[ijsonrpc-client] unmatched response dropped, sessionId={}, id={}",
          session.getId(),
          response.id());
    }
  }

  private void handleCall(WebSocketSession session, JsonRpcRequest request) {
    if (log.isDebugEnabled()) {
      log.debug(
          "[ijsonrpc-client] reverse call received, method={}, id={}",
          request.method(),
          request.id());
    }
    dispatcher
        .dispatchAsync(request)
        .whenComplete(
            (response, ignored) -> {
              try {
                String payload = codec.encodeResponse(response);
                long bytes = JsonRpcMessageLimits.utf8Length(payload);
                if (bytes > maxMessageBytes) {
                  log.warn(
                      "[ijsonrpc-client] response too large, error response sent instead, method={},"
                          + " id={}, bytes={}, limit={}",
                      request.method(),
                      request.id(),
                      bytes,
                      maxMessageBytes);
                  payload =
                      codec.encodeResponse(
                          JsonRpcResponse.failure(
                              request.id(), JsonRpcError.responseTooLarge(bytes, maxMessageBytes)));
                }
                sendLock.lock();
                try {
                  session.sendMessage(new TextMessage(payload));
                  if (log.isDebugEnabled()) {
                    log.debug(
                        "[ijsonrpc-client] response sent, method={}, id={}",
                        request.method(),
                        request.id());
                  }
                } finally {
                  sendLock.unlock();
                }
              } catch (Exception e) {
                log.warn(
                    "[ijsonrpc-client] response writeback failed, method={}, id={}, err={}",
                    request.method(),
                    request.id(),
                    e);
              }
            });
  }

  private void handleNotify(WebSocketSession session, JsonRpcRequest request) {
    if ("_ack".equals(request.method())) {
      handleAck(request);
      return;
    }
    if ("_pong".equals(request.method())) {
      refreshPongOnSameSession(session);
      return;
    }
    if (log.isDebugEnabled()) {
      log.debug("[ijsonrpc-client] notify ignored, method={}", request.method());
    }
  }

  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  private void refreshPongOnSameSession(WebSocketSession session) {
    if (session == this.session) {
      this.lastPongAt = System.nanoTime();
      if (log.isDebugEnabled()) {
        log.debug("[ijsonrpc-client] pong received, liveness refreshed");
      }
    } else {
      if (log.isDebugEnabled()) {
        log.debug(
            "[ijsonrpc-client] stale pong from superseded/unadopted session ignored, sessionId={}",
            session.getId());
      }
    }
  }

  private void handleAck(JsonRpcRequest request) {
    Object raw = request.params() instanceof Map<?, ?> m ? m.get("ackId") : null;
    String ackId = stringifyAckId(raw);
    Consumer<String> listener = ackListener;
    if (ackId != null && listener != null) {
      listener.accept(ackId);
      if (log.isDebugEnabled()) {
        log.debug("[ijsonrpc-client] ack received, ackId={}", ackId);
      }
    } else {
      log.warn("[ijsonrpc-client] ack ignored (no ackId or no listener), ackId={}", raw);
    }
  }

  private static String stringifyAckId(Object raw) {
    if (raw instanceof String s) {
      return s;
    }
    if (raw instanceof Number n) {
      return n.toString();
    }
    return null;
  }
}
