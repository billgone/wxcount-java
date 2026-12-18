/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Ticker;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import com.wxcount.common.exception.SystemException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CaffeineTypedCacheTest {

  private static final Instant NOW = Instant.parse("2026-12-18T00:00:00Z");

  @Test
  void get_loadsMissingValue() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));

    assertSame(value, cache.get("key", key -> value));
  }

  @Test
  void get_returnsCachedValueWithoutLoadingAgain() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    AtomicInteger loadCount = new AtomicInteger();

    cache.get(
        "key",
        key -> {
          loadCount.incrementAndGet();
          return value;
        });
    TestValue result =
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return new TestValue(2, NOW.plusSeconds(60));
            });

    assertSame(value, result);
    assertEquals(1, loadCount.get());
  }

  @Test
  void get_doesNotCacheNull() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    AtomicInteger loadCount = new AtomicInteger();

    assertNull(
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return null;
            }));
    assertNull(
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return null;
            }));

    assertEquals(2, loadCount.get());
  }

  @Test
  void get_propagatesLoaderExceptionWithoutCaching() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    RuntimeException failure = new RuntimeException("加载失败");
    AtomicInteger loadCount = new AtomicInteger();

    RuntimeException thrown =
        assertThrows(
            RuntimeException.class,
            () ->
                cache.get(
                    "key",
                    key -> {
                      loadCount.incrementAndGet();
                      throw failure;
                    }));

    assertSame(failure, thrown);
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    assertSame(
        value,
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return value;
            }));
    assertEquals(2, loadCount.get());
  }

  @Test
  void get_loadsDifferentKeysIndependently() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue first = new TestValue(1, NOW.plusSeconds(60));
    TestValue second = new TestValue(2, NOW.plusSeconds(60));
    AtomicInteger loadCount = new AtomicInteger();
    Function<String, TestValue> loader =
        key -> {
          loadCount.incrementAndGet();
          return "first".equals(key) ? first : second;
        };

    assertSame(first, cache.get("first", loader));
    assertSame(second, cache.get("second", loader));
    assertEquals(2, loadCount.get());
  }

  @Test
  void build_rejectsMissingMaximumSize() {
    TypedCacheBuilder<String, TestValue> builder =
        TypedCacheBuilder.<String, TestValue>create()
            .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
            .ticker(Ticker.systemTicker());

    SystemException thrown = assertThrows(SystemException.class, builder::build);

    assertEquals("maximumSize 必须设置且大于 0", thrown.getMessage());
  }

  @Test
  void build_rejectsNonPositiveMaximumSize() {
    assertThrows(
        SystemException.class,
        () -> TypedCacheBuilder.<String, TestValue>create().maximumSize(0).build());
    assertThrows(
        SystemException.class,
        () -> TypedCacheBuilder.<String, TestValue>create().maximumSize(-1).build());
  }

  @Test
  void build_rejectsMissingClock() {
    TypedCacheBuilder<String, TestValue> builder =
        TypedCacheBuilder.<String, TestValue>create().maximumSize(10).ticker(Ticker.systemTicker());

    SystemException thrown = assertThrows(SystemException.class, builder::build);

    assertEquals("clock 必须设置", thrown.getMessage());
  }

  @Test
  void build_rejectsMissingTicker() {
    TypedCacheBuilder<String, TestValue> builder =
        TypedCacheBuilder.<String, TestValue>create()
            .maximumSize(10)
            .clock(Clock.fixed(NOW, ZoneId.of("UTC")));

    SystemException thrown = assertThrows(SystemException.class, builder::build);

    assertEquals("ticker 必须设置", thrown.getMessage());
  }

  private static TypedCacheBuilder<String, TestValue> validBuilder() {
    return TypedCacheBuilder.<String, TestValue>create()
        .maximumSize(100)
        .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
        .ticker(Ticker.systemTicker());
  }

  private record TestValue(long id, Instant expiresAt) implements ExpiringCacheValue {}
}
