/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

public final class JsonRpcMessageLimits {

  public static final int DEFAULT_MAX_MESSAGE_BYTES = 8 * 1024 * 1024;

  public static final int LOWEST_ALLOWED_MAX_MESSAGE_BYTES = 512;

  public static final int MIN_MAX_MESSAGE_BYTES = LOWEST_ALLOWED_MAX_MESSAGE_BYTES;

  public static final int HIGHEST_ALLOWED_MAX_MESSAGE_BYTES = 64 * 1024 * 1024;

  private JsonRpcMessageLimits() {}

  public static long utf8Length(CharSequence text) {
    int length = text.length();
    long bytes = length;
    int index = 0;
    while (index < length) {
      char c = text.charAt(index);
      if (c < 0x80) {
        index++;
      } else if (c < 0x800) {
        bytes++;
        index++;
      } else if (Character.isHighSurrogate(c)
          && index + 1 < length
          && Character.isLowSurrogate(text.charAt(index + 1))) {

        bytes += 2;
        index += 2;
      } else {

        bytes += 2;
        index++;
      }
    }
    return bytes;
  }

  static boolean exceeds(CharSequence text, long maxBytes) {
    return utf8Length(text) > maxBytes;
  }

  static void requireWithin(CharSequence payload, long maxBytes, String what) {
    long bytes = utf8Length(payload);
    if (bytes > maxBytes) {
      throw new JsonRpcException(
          IjsonrpcErrorCode.MESSAGE_TOO_LARGE,
          "message too large: bytes=" + bytes + ", limit=" + maxBytes + " (" + what + ")",
          bytes,
          maxBytes);
    }
  }
}
