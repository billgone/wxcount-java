/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.exception.SystemException;

public class JsonRpcException extends SystemException {

  private final transient JsonRpcError rpcError;
  private final long messageBytes;
  private final long messageLimit;

  public JsonRpcException(JsonRpcError rpcError) {
    super(IjsonrpcErrorCode.PROTOCOL_VIOLATION, rpcError.message());
    this.rpcError = rpcError;
    this.messageBytes = -1;
    this.messageLimit = -1;
  }

  public JsonRpcException(IjsonrpcErrorCode code, String message) {
    this(code, message, -1, -1);
  }

  public JsonRpcException(IjsonrpcErrorCode code, String message, Throwable cause) {
    super(code, message, cause);
    this.rpcError = null;
    this.messageBytes = -1;
    this.messageLimit = -1;
  }

  public JsonRpcException(
      IjsonrpcErrorCode code, String message, long messageBytes, long messageLimit) {
    super(code, message);
    this.rpcError = null;
    this.messageBytes = messageBytes;
    this.messageLimit = messageLimit;
  }

  public long messageBytes() {
    return messageBytes;
  }

  public long messageLimit() {
    return messageLimit;
  }

  public JsonRpcError rpcError() {
    return rpcError;
  }
}
