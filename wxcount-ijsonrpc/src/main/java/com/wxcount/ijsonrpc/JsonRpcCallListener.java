/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import java.util.concurrent.CompletableFuture;
import org.springframework.web.socket.WebSocketSession;

@FunctionalInterface
public interface JsonRpcCallListener {

  @SuppressWarnings("PMD.CloseResource")
  CompletableFuture<JsonRpcResponse> onCall(
      String connectionKey, WebSocketSession session, JsonRpcRequest request);
}
