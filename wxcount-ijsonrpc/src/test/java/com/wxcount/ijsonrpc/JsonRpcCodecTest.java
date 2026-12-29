/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.ijsonrpc;

import com.wxcount.common.json.JacksonHelper;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonRpcCodecTest {

  private final JsonRpcCodec codec = new JsonRpcCodec(JacksonHelper.DEFAULT);

  @Test
  void streamingHeaderSkipsNestedPayloadsAndPreservesTopLevelSemantics() {
    JsonRpcCodec.OversizedHeader call =
        codec.parseOversizedHeader(
            "{\"params\":{\"method\":\"nested\",\"id\":999,\"deep\":[[[1]]]},\"method\":\"real\",\"id\":7}");
    assertThat(call.method()).isEqualTo("real");
    assertThat(call.id()).isEqualTo(7L);
    assertThat(call.response()).isFalse();

    JsonRpcCodec.OversizedHeader response =
        codec.parseOversizedHeader("{\"result\":{\"id\":999},\"id\":8}");
    assertThat(response.id()).isEqualTo(8L);
    assertThat(response.response()).isTrue();

    JsonRpcCodec.OversizedHeader noId =
        codec.parseOversizedHeader("{\"method\":\"notify\",\"params\":[1,2,3]}");
    assertThat(noId.id()).isNull();
    assertThat(noId.response()).isFalse();
  }

  @Test
  void streamingHeaderRejectsBadJsonAndInvalidEnvelopes() {
    for (String invalid :
        new String[] {
          "{\"method\":\"x\"",
          "[]",
          "{\"id\":1} trailing",
          "{\"method\":null,\"id\":1}",
          "{\"method\":\"x\",\"id\":{}}",
          "{\"jsonrpc\":null,\"id\":1}",
          "{\"jsonrpc\":\"1.0\",\"id\":1}",
          "{\"result\":null,\"error\":null}"
        }) {
      assertThatThrownBy(() -> codec.parseOversizedHeader(invalid))
          .as("invalid frame: %s", invalid)
          .isInstanceOf(JsonRpcException.class);
    }
  }

  @Test
  void streamingHeaderRejectsBlankNonScalarMembersAndTrailingObject() {

    assertThatThrownBy(() -> codec.parseOversizedHeader("   "))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().message()).isEqualTo("empty message"));

    assertThatThrownBy(() -> codec.parseOversizedHeader("{\"method\":{},\"id\":1}"))
        .isInstanceOf(JsonRpcException.class)
        .hasMessageContaining("method must be a scalar");
    assertThatThrownBy(() -> codec.parseOversizedHeader("{\"jsonrpc\":[],\"method\":\"x\"}"))
        .isInstanceOf(JsonRpcException.class)
        .hasMessageContaining("jsonrpc must be a scalar");

    assertThatThrownBy(() -> codec.parseOversizedHeader("{\"id\":1} {\"id\":2}"))
        .isInstanceOf(JsonRpcException.class)
        .hasMessageContaining("trailing content");
  }

  @Test
  void decodeRequestRejectsNonObjectJsonViaTreePath() {

    assertThatThrownBy(() -> codec.decodeRequest("[1,2,3]"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.PARSE_ERROR));
  }

  @Test
  void roundTripsCallRequest() {
    JsonRpcRequest req = JsonRpcRequest.call("slot.acquire", Map.of("category", "pg"), 7L);
    JsonRpcRequest back = codec.decodeRequest(codec.encodeRequest(req));
    assertThat(back.jsonrpc()).isEqualTo("2.0");
    assertThat(back.method()).isEqualTo("slot.acquire");
    assertThat(back.id()).isEqualTo(7L);
  }

  @Test
  void notifyOmitsId() {
    String json = codec.encodeRequest(JsonRpcRequest.notify("agent.register", Map.of("k", "v")));
    assertThat(json).doesNotContain("\"id\"");
  }

  @Test
  void roundTripsSuccessResponse() {
    JsonRpcResponse resp = JsonRpcResponse.success(3L, Map.of("slotId", "s-1"));
    JsonRpcResponse back = codec.decodeResponse(codec.encodeResponse(resp));
    assertThat(back.id()).isEqualTo(3L);
    assertThat(back.error()).isNull();
  }

  @Test
  void roundTripsErrorResponse() {
    JsonRpcResponse resp = JsonRpcResponse.failure(4L, JsonRpcError.methodNotFound("x.y"));
    JsonRpcResponse back = codec.decodeResponse(codec.encodeResponse(resp));
    assertThat(back.error().code()).isEqualTo(JsonRpcError.METHOD_NOT_FOUND);
  }

  @Test
  void parseFailureThrowsParseError() {
    assertThatThrownBy(() -> codec.decodeRequest("{not json"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.PARSE_ERROR));
  }

  @Test
  void responseShapeRequiresNoMethodAndResultOrErrorOnBothParsingPaths() {
    String[] responses = {
      "{\"jsonrpc\":\"2.0\",\"result\":\"r\",\"id\":1}",
      "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32601,\"message\":\"no\"},\"id\":1}",
      "{\"result\":\"r\",\"id\":1}",
      "{\"jsonrpc\":\"2.0\",\"result\":null}"
    };
    for (String response : responses) {
      assertThat(codec.isResponse(response)).as("response frame: %s", response).isTrue();
      assertThat(codec.parseOversizedHeader(response).response())
          .as("streaming header agrees on response frame: %s", response)
          .isTrue();
    }

    String[] requests =
        new String[] {
          "{\"jsonrpc\":\"2.0\",\"method\":\"x.y\",\"params\":{}}",

          "{\"jsonrpc\":\"2.0\",\"method\":\"x.y\",\"params\":{\"result\":\"embedded\"}}",

          "{\"jsonrpc\":\"2.0\",\"method\":\"x.y\",\"id\":1,\"result\":\"embedded\"}",
          "{\"jsonrpc\":\"2.0\",\"method\":\"agent.register\",\"error\":{\"code\":-1,\"message\":\"x\"}}"
        };
    for (String request : requests) {
      assertThat(codec.isResponse(request)).as("request frame: %s", request).isFalse();
      assertThat(codec.parseOversizedHeader(request).response())
          .as("streaming header agrees on request frame: %s", request)
          .isFalse();
    }

    assertThat(codec.isResponse("{\"jsonrpc\":\"2.0\",\"id\":1}")).isFalse();
    assertThat(codec.parseOversizedHeader("{\"jsonrpc\":\"2.0\",\"id\":1}").isGarbage()).isTrue();
  }

  @Test
  void responseParseFailureThrowsParseError() {
    assertThatThrownBy(() -> codec.decodeResponse("{not json"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.PARSE_ERROR));
  }

  @Test
  void blankOrNullRequestThrowsEmptyRequest() {

    for (String blank : new String[] {null, "   "}) {
      assertThatThrownBy(() -> codec.decodeRequest(blank))
          .isInstanceOf(JsonRpcException.class)
          .satisfies(
              e -> {
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.PARSE_ERROR);
                assertThat(((JsonRpcException) e).rpcError().message()).isEqualTo("empty request");
              });
    }
  }

  @Test
  void nullResultSuccessResponseKeepsResultMemberOnWire() {

    String wire = codec.encodeResponse(JsonRpcResponse.success(7L, null));
    assertThat(wire).contains("\"result\":null");
    assertThat(codec.isResponse(wire)).isTrue();
    JsonRpcResponse back = codec.decodeResponse(wire);
    assertThat(back.result()).isNull();
    assertThat(back.error()).isNull();
    assertThat(back.id()).isEqualTo(7L);
  }

  @Test
  void failureResponseOmitsResultMemberOnWire() {

    String wire =
        codec.encodeResponse(JsonRpcResponse.failure(9L, JsonRpcError.methodNotFound("x.y")));
    assertThat(wire).doesNotContain("\"result\"");
    assertThat(codec.isResponse(wire)).isTrue();

    JsonRpcResponse back = codec.decodeResponse(wire);
    assertThat(back.result()).isNull();
    assertThat(back.error().code()).isEqualTo(JsonRpcError.METHOD_NOT_FOUND);
    assertThat(back.id()).isEqualTo(9L);
  }

  @Test
  void blankOrNullResponseThrowsEmptyResponse() {
    for (String blank : new String[] {null, "   "}) {
      assertThatThrownBy(() -> codec.decodeResponse(blank))
          .isInstanceOf(JsonRpcException.class)
          .satisfies(
              e -> {
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.PARSE_ERROR);
                assertThat(((JsonRpcException) e).rpcError().message()).isEqualTo("empty response");
              });
    }
  }

  @Test
  void successResponseWireCarriesJsonrpcMemberFirst() {

    String wire = codec.encodeResponse(JsonRpcResponse.success(3L, "ok"));
    assertThat(wire).startsWith("{\"jsonrpc\":\"2.0\"");
    assertThat(wire).contains("\"result\":\"ok\"");
  }

  @Test
  void failureResponseWireCarriesJsonrpcMember() {
    String wire =
        codec.encodeResponse(JsonRpcResponse.failure(4L, JsonRpcError.methodNotFound("x.y")));
    assertThat(wire).startsWith("{\"jsonrpc\":\"2.0\"");
    assertThat(wire).contains("\"error\"");
  }

  @Test
  void decodeStandardSuccessResponseRoundTrip() {

    String wire = "{\"jsonrpc\":\"2.0\",\"result\":{\"slotId\":\"s-1\"},\"id\":3}";
    assertThat(codec.isResponse(wire)).isTrue();
    JsonRpcResponse back = codec.decodeResponse(wire);
    assertThat(back.result()).isEqualTo(Map.of("slotId", "s-1"));
    assertThat(back.error()).isNull();
    assertThat(back.id()).isEqualTo(3L);
  }

  @Test
  void decodeStandardErrorResponseRoundTrip() {
    String wire = "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32601,\"message\":\"no\"},\"id\":4}";
    assertThat(codec.isResponse(wire)).isTrue();
    JsonRpcResponse back = codec.decodeResponse(wire);
    assertThat(back.error().code()).isEqualTo(JsonRpcError.METHOD_NOT_FOUND);
    assertThat(back.result()).isNull();
  }

  @Test
  void decodeRequestMissingMethodThrowsInvalidRequest() {
    assertThatThrownBy(() -> codec.decodeRequest("{\"jsonrpc\":\"2.0\",\"id\":1}"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.INVALID_REQUEST));
  }

  @Test
  void decodeRequestWithWrongVersionThrowsInvalidRequest() {
    assertThatThrownBy(
            () -> codec.decodeRequest("{\"jsonrpc\":\"1.0\",\"method\":\"a.b\",\"id\":1}"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.INVALID_REQUEST));
  }

  @Test
  void decodeRequestWithoutVersionMemberIsTolerated() {

    JsonRpcRequest req = codec.decodeRequest("{\"method\":\"a.b\",\"id\":1}");
    assertThat(req.method()).isEqualTo("a.b");
    assertThat(req.jsonrpc()).isNull();
  }

  @Test
  void decodeResponseWithBothResultAndErrorThrowsInvalidRequest() {

    assertThatThrownBy(
            () ->
                codec.decodeResponse(
                    "{\"jsonrpc\":\"2.0\",\"result\":null,\"error\":{\"code\":-32603,\"message\":\"x\"},\"id\":1}"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.INVALID_REQUEST));
    assertThatThrownBy(
            () ->
                codec.decodeResponse(
                    "{\"jsonrpc\":\"2.0\",\"result\":\"r\",\"error\":{\"code\":-32603,\"message\":\"x\"},\"id\":1}"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.INVALID_REQUEST));
  }

  @Test
  void decodeResponseWithWrongVersionThrowsInvalidRequest() {
    assertThatThrownBy(
            () -> codec.decodeResponse("{\"jsonrpc\":\"1.0\",\"result\":\"r\",\"id\":1}"))
        .isInstanceOf(JsonRpcException.class)
        .satisfies(
            e ->
                assertThat(((JsonRpcException) e).rpcError().code())
                    .isEqualTo(JsonRpcError.INVALID_REQUEST));
  }

  @Test
  void decodeResponseWithoutVersionMemberIsTolerated() {
    JsonRpcResponse back = codec.decodeResponse("{\"result\":\"r\",\"id\":1}");
    assertThat(back.result()).isEqualTo("r");
    assertThat(back.id()).isEqualTo(1L);
  }
}
