/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class JsonRpcPublicApiCompatibilityTest {

  @Test
  void bothFailureOverloadsRemainPublicAndNullUsesTheBoxedOverload() throws Exception {
    Method primitive = JsonRpcResponse.class.getMethod("failure", long.class, JsonRpcError.class);
    Method boxed = JsonRpcResponse.class.getMethod("failure", Long.class, JsonRpcError.class);
    assertThat(Modifier.isPublic(primitive.getModifiers())).isTrue();
    assertThat(Modifier.isPublic(boxed.getModifiers())).isTrue();
    assertThat(
            Arrays.stream(JsonRpcResponse.class.getDeclaredMethods())
                .filter(method -> method.getName().equals("failure")))
        .hasSize(2);

    JsonRpcError error = JsonRpcError.requestTooLarge(513, 512);
    assertThat(JsonRpcResponse.failure(7L, error).id()).isEqualTo(7L);
    assertThat(JsonRpcResponse.failure((Long) null, error).id()).isNull();
  }

  @Test
  void fourArgumentExceptionConstructorRemainsPublicAndCallable() throws Exception {
    JsonRpcException exception =
        new JsonRpcException(IjsonrpcErrorCode.MESSAGE_TOO_LARGE, "too large", 513, 512);
    assertThat(
            Modifier.isPublic(
                JsonRpcException.class
                    .getConstructor(IjsonrpcErrorCode.class, String.class, long.class, long.class)
                    .getModifiers()))
        .isTrue();
    assertThat(exception.messageBytes()).isEqualTo(513);
    assertThat(exception.messageLimit()).isEqualTo(512);
  }

  @Test
  void legacyMinimumConstantRemainsAnAliasOfTheCurrentName() {
    assertThat(JsonRpcMessageLimits.MIN_MAX_MESSAGE_BYTES).isEqualTo(512);
    assertThat(JsonRpcMessageLimits.MIN_MAX_MESSAGE_BYTES)
        .isEqualTo(JsonRpcMessageLimits.LOWEST_ALLOWED_MAX_MESSAGE_BYTES);
  }
}
