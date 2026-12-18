/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Ticker;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import com.wxcount.common.exception.SystemException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
  void get_expiresEntryOnlyAfterExpiresAt() {
    AtomicReference<Instant> currentTime = new AtomicReference<>(NOW);
    TypedCache<String, TestValue> cache = mutableBuilder(currentTime).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(5));
    AtomicInteger loadCount = new AtomicInteger();

    assertSame(
        value,
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return value;
            }));
    currentTime.set(NOW.plusSeconds(5));
    assertSame(
        value,
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return new TestValue(2, NOW.plusSeconds(10));
            }));
    assertEquals(1, loadCount.get());

    currentTime.set(NOW.plusSeconds(5).plusNanos(1));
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
  void get_doesNotCacheValueAlreadyExpiredWhenLoaded() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue expiredValue = new TestValue(1, NOW.minusNanos(1));
    TestValue freshValue = new TestValue(2, NOW.plusSeconds(60));
    AtomicInteger loadCount = new AtomicInteger();

    assertNull(
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return expiredValue;
            }));
    assertEquals(0, cache.estimatedSize(), "已过期的加载结果不得进入缓存");
    assertEquals(1, loadCount.get());
    assertSame(
        freshValue,
        cache.get(
            "key",
            key -> {
              loadCount.incrementAndGet();
              return freshValue;
            }));

    assertEquals(2, loadCount.get());
  }

  @Test
  void get_evictsEntriesBeyondMaximumSize() throws InterruptedException {
    TypedCache<String, TestValue> cache =
        TypedCacheBuilder.<String, TestValue>create()
            .maximumSize(2)
            .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
            .ticker(Ticker.systemTicker())
            .build();
    AtomicInteger loadCount = new AtomicInteger();
    Function<String, TestValue> loader =
        key -> {
          loadCount.incrementAndGet();
          return new TestValue(loadCount.get(), NOW.plusSeconds(60));
        };

    cache.get("first", loader);
    cache.get("second", loader);
    cache.get("third", loader);
    awaitMaximumSize(cache, 2);
    assertEquals(3, loadCount.get());

    cache.get("first", loader);
    cache.get("second", loader);
    cache.get("third", loader);
    awaitMaximumSize(cache, 2);

    assertTrue(loadCount.get() > 3, "被淘汰的 key 再次读取时必须重新加载");
  }

  @Test
  void invalidate_removesOnlyRequestedKey() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue first = new TestValue(1, NOW.plusSeconds(60));
    TestValue second = new TestValue(2, NOW.plusSeconds(60));
    cache.get("first", key -> first);
    cache.get("second", key -> second);

    cache.invalidate("first", TestReason.RELOAD);

    assertFalse(cache.containsKey("first"));
    assertTrue(cache.containsKey("second"));
    assertSame(second, cache.get("second", key -> new TestValue(3, NOW.plusSeconds(60))));
  }

  @Test
  void invalidateIf_removesOnlyMatchingEntriesAndReturnsCount() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    cache.get("first", key -> new TestValue(1, NOW.plusSeconds(60)));
    cache.get("second", key -> new TestValue(2, NOW.plusSeconds(60)));
    cache.get("third", key -> new TestValue(3, NOW.plusSeconds(60)));

    int removed = cache.invalidateIf((key, value) -> value.id() <= 2, TestReason.RELOAD);

    assertEquals(2, removed);
    assertFalse(cache.containsKey("first"));
    assertFalse(cache.containsKey("second"));
    assertTrue(cache.containsKey("third"));
  }

  @Test
  void invalidateIf_returnsOneForMatchingKeyAndValueAndZeroWhenNothingMatches() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    cache.get("first", key -> new TestValue(1, NOW.plusSeconds(60)));
    cache.get("second", key -> new TestValue(2, NOW.plusSeconds(60)));

    int removed =
        cache.invalidateIf(
            (key, value) -> "first".equals(key) && value.id() == 1, TestReason.RELOAD);

    assertEquals(1, removed);
    assertFalse(cache.containsKey("first"));
    assertTrue(cache.containsKey("second"));
    assertEquals(0, cache.invalidateIf((key, value) -> value.id() < 0, TestReason.RELOAD));
    assertTrue(cache.containsKey("second"));
  }

  @Test
  void invalidateAll_removesAllEntries() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    cache.get("first", key -> new TestValue(1, NOW.plusSeconds(60)));
    cache.get("second", key -> new TestValue(2, NOW.plusSeconds(60)));

    cache.invalidateAll();

    assertEquals(0, cache.estimatedSize());
  }

  @Test
  void containsKey_detectsPresentMissingInvalidatedAndExpiredEntries() {
    AtomicReference<Instant> currentTime = new AtomicReference<>(NOW);
    TypedCache<String, TestValue> cache = mutableBuilder(currentTime).ticker(() -> 0L).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(5));

    assertFalse(cache.containsKey("missing"));
    cache.get("key", key -> value);
    assertTrue(cache.containsKey("key"));

    cache.invalidate("key", TestReason.RELOAD);
    assertFalse(cache.containsKey("key"));

    cache.get("key", key -> value);
    currentTime.set(NOW.plusSeconds(5).plusNanos(1));
    assertEquals(1, cache.estimatedSize(), "固定 Ticker 下 Caffeine 不得提前自动清除条目");
    assertFalse(cache.containsKey("key"));
    assertEquals(0, cache.estimatedSize(), "containsKey 发现 Clock 已过期时必须主动清除条目");
  }

  @Test
  void containsKey_doesNotTriggerLoading() {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    AtomicInteger loadCount = new AtomicInteger();
    cache.get(
        "key",
        key -> {
          loadCount.incrementAndGet();
          return value;
        });

    assertTrue(cache.containsKey("key"));
    assertFalse(cache.containsKey("missing"));
    assertEquals(1, loadCount.get(), "containsKey 不得触发 loader");
  }

  @Test
  void invalidateAll_onEmptyCacheDoesNotThrow() {
    TypedCache<String, TestValue> cache = validBuilder().build();

    cache.invalidateAll();

    assertEquals(0, cache.estimatedSize());
  }

  @Test
  void expiry_returnsZeroWhenExpiresAtEqualsNow() {
    Clock clock = Clock.fixed(NOW, ZoneId.of("UTC"));
    Expiry<String, TestValue> expiry = CaffeineTypedCache.expiry(clock);

    assertEquals(0, expiry.expireAfterCreate("key", new TestValue(1, NOW), 0));
  }

  @Test
  void expiry_returnsZeroWhenExpiresAtIsBeforeNow() {
    Clock clock = Clock.fixed(NOW, ZoneId.of("UTC"));
    Expiry<String, TestValue> expiry = CaffeineTypedCache.expiry(clock);

    assertEquals(0, expiry.expireAfterCreate("key", new TestValue(1, NOW.minusNanos(1)), 0));
  }

  @Test
  void expiry_capsRemainingDurationWithoutOverflow() {
    Clock clock = Clock.fixed(NOW, ZoneId.of("UTC"));
    Expiry<String, TestValue> expiry = CaffeineTypedCache.expiry(clock);

    assertEquals(Long.MAX_VALUE, expiry.expireAfterCreate("key", new TestValue(1, Instant.MAX), 0));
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

  private static void awaitMaximumSize(TypedCache<?, ?> cache, long maximumSize)
      throws InterruptedException {
    long deadline = System.nanoTime() + 5_000_000_000L;
    while (cache.estimatedSize() > maximumSize && System.nanoTime() < deadline) {
      Thread.sleep(1);
    }
    assertFalse(cache.estimatedSize() > maximumSize);
  }

  private static TypedCacheBuilder<String, TestValue> mutableBuilder(
      AtomicReference<Instant> currentTime) {
    Clock clock =
        new Clock() {
          @Override
          public ZoneId getZone() {
            return ZoneId.of("UTC");
          }

          @Override
          public Clock withZone(ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return currentTime.get();
          }
        };
    return TypedCacheBuilder.<String, TestValue>create()
        .maximumSize(100)
        .clock(clock)
        .ticker(() -> Duration.between(NOW, currentTime.get()).toNanos());
  }

  private static TypedCacheBuilder<String, TestValue> validBuilder() {
    return TypedCacheBuilder.<String, TestValue>create()
        .maximumSize(100)
        .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
        .ticker(Ticker.systemTicker());
  }

  private record TestValue(long id, Instant expiresAt) implements ExpiringCacheValue {}

  private enum TestReason {
    RELOAD
  }
}
