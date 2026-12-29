/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.error.ErrorCodeRegistry;
import com.wxcount.common.json.JacksonHelper;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class JsonRpcMessagesTest {

  @Test
  void callCarriesIdAndVersion() {
    JsonRpcRequest req = JsonRpcRequest.call("slot.acquire", Map.of("k", "v"), 7L);
    assertThat(req.jsonrpc()).isEqualTo("2.0");
    assertThat(req.method()).isEqualTo("slot.acquire");
    assertThat(req.id()).isEqualTo(7L);
    assertThat(req.isNotification()).isFalse();
  }

  @Test
  void notifyHasNoId() {
    JsonRpcRequest req = JsonRpcRequest.notify("agent.shutdown", null);
    assertThat(req.id()).isNull();
    assertThat(req.isNotification()).isTrue();
  }

  @Test
  void responseFactoriesAreExclusive() {
    JsonRpcResponse ok = JsonRpcResponse.success(1L, "result");
    assertThat(ok.result()).isEqualTo("result");
    assertThat(ok.error()).isNull();
    assertThat(ok.id()).isEqualTo(1L);

    JsonRpcResponse fail = JsonRpcResponse.failure(2L, JsonRpcError.internalError("boom"));
    assertThat(fail.result()).isNull();
    assertThat(fail.error().code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
    assertThat(fail.id()).isEqualTo(2L);
  }

  @Test
  void standardErrorCodesMatchSpec() {
    assertThat(JsonRpcError.PARSE_ERROR).isEqualTo(-32700);
    assertThat(JsonRpcError.INVALID_REQUEST).isEqualTo(-32600);
    assertThat(JsonRpcError.METHOD_NOT_FOUND).isEqualTo(-32601);
    assertThat(JsonRpcError.INTERNAL_ERROR).isEqualTo(-32603);
    assertThat(JsonRpcError.methodNotFound("x.y").message()).isEqualTo("method not found: x.y");
  }

  @Test
  void internalErrorFactoryFallsBackOnNullMessage() {

    assertThat(JsonRpcError.internalError(null).message()).isNotNull();
    assertThat(JsonRpcError.internalError(null).code()).isEqualTo(JsonRpcError.INTERNAL_ERROR);
    assertThat(JsonRpcError.internalError("boom").message()).isEqualTo("boom");
  }

  @Test
  void applicationErrorPinsWireCodeAndCarriesData() {
    Map<String, Object> data = Map.of("httpStatus", 409);
    JsonRpcError error = JsonRpcError.applicationError("m", data);
    assertThat(error.code()).isEqualTo(-32_000);
    assertThat(error.message()).isEqualTo("m");
    assertThat(error.data()).isEqualTo(data);
    String wire =
        new JsonRpcCodec(JacksonHelper.DEFAULT).encodeResponse(JsonRpcResponse.failure(1L, error));
    assertThat(wire).contains("\"code\":-32000").contains("\"httpStatus\":409");
  }

  @Test
  void errorCodesAreRegisteredWithPrefixAndSegment() {
    for (IjsonrpcErrorCode c : IjsonrpcErrorCode.values()) {
      assertThat(c.modulePrefix()).isEqualTo("IJRPC");
      assertThat(c.sequence()).isBetween(6001, 6999);
      assertThat(c.code()).startsWith("IJRPC-6");
      assertThat(c.httpStatus()).isBetween(500, 599);
      assertThat(c.messageKey()).startsWith("ijsonrpc.");

      assertThat(ErrorCodeRegistry.isRegistered(c.code())).isTrue();
    }
  }

  @Test
  void jsonRpcErrorConstructorCarriesProtocolViolationCode() {

    JsonRpcException protocolViolation =
        new JsonRpcException(new JsonRpcError(JsonRpcError.INVALID_REQUEST, "bad frame", null));
    assertThat(protocolViolation.rpcError()).isNotNull();
    assertThat(protocolViolation.rpcError().code()).isEqualTo(JsonRpcError.INVALID_REQUEST);
    assertThat(protocolViolation.getMessage()).isEqualTo("bad frame");
    assertThat(protocolViolation.getErrorCode()).isEqualTo(IjsonrpcErrorCode.PROTOCOL_VIOLATION);

    JsonRpcException local = new JsonRpcException(IjsonrpcErrorCode.INVOKE_TIMEOUT, "timeout");
    assertThat(local.rpcError()).isNull();
    assertThat(local.getErrorCode()).isEqualTo(IjsonrpcErrorCode.INVOKE_TIMEOUT);

    JsonRpcException withCause =
        new JsonRpcException(
            IjsonrpcErrorCode.CONNECTION_FAILED, "refused", new RuntimeException("x"));
    assertThat(withCause.rpcError()).isNull();
    assertThat(withCause.getCause()).hasMessage("x");
  }

  @Test
  void protocolViolationCodeIsRegisteredWithModulePrefix() {

    assertThat(IjsonrpcErrorCode.PROTOCOL_VIOLATION.sequence()).isEqualTo(6006);
    assertThat(IjsonrpcErrorCode.PROTOCOL_VIOLATION.code()).isEqualTo("IJRPC-6006");
    assertThat(IjsonrpcErrorCode.PROTOCOL_VIOLATION.messageKey())
        .isEqualTo("ijsonrpc.protocol_violation");
    assertThat(IjsonrpcErrorCode.PROTOCOL_VIOLATION.httpStatus()).isEqualTo(500);
    assertThat(ErrorCodeRegistry.isRegistered("IJRPC-6006")).isTrue();
  }

  @Test
  void messageTooLargeCodeIsRegisteredWithModulePrefix() {

    assertThat(IjsonrpcErrorCode.MESSAGE_TOO_LARGE.sequence()).isEqualTo(6007);
    assertThat(IjsonrpcErrorCode.MESSAGE_TOO_LARGE.code()).isEqualTo("IJRPC-6007");
    assertThat(IjsonrpcErrorCode.MESSAGE_TOO_LARGE.messageKey())
        .isEqualTo("ijsonrpc.message_too_large");
    assertThat(IjsonrpcErrorCode.MESSAGE_TOO_LARGE.httpStatus()).isEqualTo(500);
    assertThat(ErrorCodeRegistry.isRegistered("IJRPC-6007")).isTrue();
  }

  @Test
  void responseTooLargeCodeIsRegisteredWithModulePrefix() {

    assertThat(IjsonrpcErrorCode.RESPONSE_TOO_LARGE.sequence()).isEqualTo(6008);
    assertThat(IjsonrpcErrorCode.RESPONSE_TOO_LARGE.code()).isEqualTo("IJRPC-6008");
    assertThat(IjsonrpcErrorCode.RESPONSE_TOO_LARGE.messageKey())
        .isEqualTo("ijsonrpc.response_too_large");
    assertThat(IjsonrpcErrorCode.RESPONSE_TOO_LARGE.httpStatus()).isEqualTo(502);
    assertThat(ErrorCodeRegistry.isRegistered("IJRPC-6008")).isTrue();
  }

  @Test
  void jsonRpcOversizedErrorCodesPinWireValues() {

    assertThat(JsonRpcError.RESPONSE_TOO_LARGE).isEqualTo(-32001);
    assertThat(JsonRpcError.REQUEST_TOO_LARGE).isEqualTo(-32002);
  }

  @Test
  void oversizedErrorDataCarriesBytesThenLimitInStableOrder() {

    JsonRpcError request = JsonRpcError.requestTooLarge(1200, 1024);
    assertThat(request.message()).isEqualTo("request message too large: bytes=1200, limit=1024");
    JsonRpcError response = JsonRpcError.responseTooLarge(1200, 1024);
    assertThat(response.message()).isEqualTo("response message too large: bytes=1200, limit=1024");

    String wire =
        new JsonRpcCodec(JacksonHelper.DEFAULT)
            .encodeResponse(JsonRpcResponse.failure(1L, response));
    assertThat(wire.indexOf("\"bytes\"")).isLessThan(wire.indexOf("\"limit\""));
    assertThat(wire).contains("\"code\":-32001");
  }
}
