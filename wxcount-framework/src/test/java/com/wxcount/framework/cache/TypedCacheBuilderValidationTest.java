/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Ticker;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.BadRequestException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TypedCacheBuilderValidationTest {

  private static final Instant NOW = Instant.parse("2026-12-18T00:00:00Z");
  private static final String METRIC_PREFIX = "test.cache";

  @Test
  void build_rejectsNullMetricPrefixAndRegistersNothing() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCacheBuilder<String, TestValue> builder =
        baseBuilder().metrics(null, registry, Reason.class);

    BadRequestException thrown = assertThrows(BadRequestException.class, builder::build);

    assertSame(SystemErrorCode.INVALID_ARGUMENT, thrown.getErrorCode());
    assertTrue(registry.getMeters().isEmpty(), "校验失败时不得注册任何指标");
  }

  @Test
  void build_rejectsBlankMetricPrefixAndRegistersNothing() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCacheBuilder<String, TestValue> builder =
        baseBuilder().metrics("   ", registry, Reason.class);

    BadRequestException thrown = assertThrows(BadRequestException.class, builder::build);

    assertSame(SystemErrorCode.INVALID_ARGUMENT, thrown.getErrorCode());
    assertTrue(registry.getMeters().isEmpty(), "校验失败时不得注册任何指标");
  }

  @Test
  void build_rejectsNullRegistry() {
    TypedCacheBuilder<String, TestValue> builder =
        baseBuilder().metrics(METRIC_PREFIX, null, Reason.class);

    BadRequestException thrown = assertThrows(BadRequestException.class, builder::build);

    assertSame(SystemErrorCode.INVALID_ARGUMENT, thrown.getErrorCode());
  }

  @Test
  void build_withoutMetricsCreatesCacheWithoutAnyMeter() {

    TypedCache<String, TestValue> cache = baseBuilder().build();

    assertNotNull(cache);
    assertEquals(
        new TestValue(1, NOW.plusSeconds(60)),
        cache.get("key", key -> new TestValue(1, NOW.plusSeconds(60))));
  }

  private static TypedCacheBuilder<String, TestValue> baseBuilder() {
    return TypedCacheBuilder.<String, TestValue>create()
        .maximumSize(100)
        .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
        .ticker(Ticker.systemTicker());
  }

  private record TestValue(long id, Instant expiresAt) implements ExpiringCacheValue {}

  private enum Reason {
    RELOAD,
    LOGOUT
  }
}
