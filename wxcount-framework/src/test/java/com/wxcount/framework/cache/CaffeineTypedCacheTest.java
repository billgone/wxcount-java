/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import com.github.benmanes.caffeine.cache.Ticker;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import com.wxcount.common.exception.SystemException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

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
  void get_concurrentMissesLoadOnce() throws Exception {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    int threadCount = 16;
    CountDownLatch ready = new CountDownLatch(threadCount);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger loadCount = new AtomicInteger();
    Function<String, TestValue> loader =
        key -> {
          loadCount.incrementAndGet();
          loading.countDown();
          try {
            if (!release.await(10, TimeUnit.SECONDS)) {
              throw new IllegalStateException("等待释放加载结果超时");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("等待释放加载结果被中断", e);
          }
          return value;
        };
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    try {
      List<Future<TestValue>> results = new ArrayList<>();
      for (int i = 0; i < threadCount; i++) {
        results.add(
            executor.submit(
                () -> {
                  ready.countDown();
                  start.await();
                  return cache.get("key", loader);
                }));
      }
      assertTrue(ready.await(10, TimeUnit.SECONDS), "16 个线程应同时准备读取");
      start.countDown();
      assertTrue(loading.await(10, TimeUnit.SECONDS), "加载线程应已进入 loader");
      release.countDown();
      for (Future<TestValue> result : results) {
        assertSame(value, result.get(10, TimeUnit.SECONDS));
      }
      assertEquals(1, loadCount.get(), "同一个 key 并发未命中时只能加载一次");
    } finally {
      start.countDown();
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void get_invalidateDuringLoad_doesNotWriteBackOldValue() throws Exception {
    assertLoadStartedBeforeInvalidationIsNotCached(
        cache -> cache.invalidate("key", TestReason.RELOAD));
  }

  @Test
  void get_invalidateIfDuringLoad_doesNotWriteBackOldValue() throws Exception {
    assertLoadStartedBeforeInvalidationIsNotCached(
        cache -> cache.invalidateIf((key, value) -> true, TestReason.RELOAD));
  }

  @Test
  void get_invalidateAllDuringLoad_doesNotWriteBackOldValue() throws Exception {
    assertLoadStartedBeforeInvalidationIsNotCached(TypedCache::invalidateAll);
  }

  @Test
  void invalidate_concurrentOlderTimestampDoesNotOverwriteNewerTimestamp() throws Exception {
    AtomicLong currentTime = new AtomicLong(150L);
    CountDownLatch olderTimestampRead = new CountDownLatch(1);
    CountDownLatch releaseOlderTimestamp = new CountDownLatch(1);
    Ticker ticker =
        () -> {
          long value = currentTime.get();
          if (value == 100L) {
            olderTimestampRead.countDown();
            await(releaseOlderTimestamp, "恢复较旧的失效时刻");
          }
          return value;
        };
    RecordingCache recordingCache =
        new RecordingCache(
            CaffeineTypedCache.buildCache(100, Clock.fixed(NOW, ZoneId.of("UTC")), ticker));
    TypedCache<String, TestValue> cache =
        new CaffeineTypedCache<>(recordingCache, Clock.fixed(NOW, ZoneId.of("UTC")), ticker);
    TestValue oldValue = new TestValue(1, NOW.plusSeconds(60));
    TestValue newValue = new TestValue(2, NOW.plusSeconds(60));
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch releaseLoader = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TestValue> loading =
          executor.submit(
              () ->
                  cache.get(
                      "key",
                      key -> {
                        loaded.countDown();
                        await(releaseLoader, "释放加载结果");
                        return oldValue;
                      }));
      assertTrue(loaded.await(10, TimeUnit.SECONDS));
      currentTime.set(100L);
      Future<?> olderInvalidation =
          executor.submit(
              () -> {
                cache.invalidateAll();
                return null;
              });
      assertTrue(olderTimestampRead.await(10, TimeUnit.SECONDS));
      currentTime.set(200L);
      cache.invalidateAll();
      releaseOlderTimestamp.countDown();
      olderInvalidation.get(10, TimeUnit.SECONDS);
      currentTime.set(300L);
      releaseLoader.countDown();

      assertSame(oldValue, loading.get(10, TimeUnit.SECONDS));
      assertEquals(1, recordingCache.mappingResults.size());
      assertNull(recordingCache.mappingResults.get(0), "较旧失效时刻不得回退记录，映射函数必须返回 null");
      assertSame(newValue, cache.get("key", key -> newValue));
      assertEquals(2, recordingCache.mappingResults.size());
    } finally {
      releaseOlderTimestamp.countDown();
      releaseLoader.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void get_sixteenCallersShareLoadDuringInvalidate() throws Exception {
    assertSixteenCallersShareLoadDuringInvalidation(
        cache -> cache.invalidate("key", TestReason.RELOAD));
  }

  @Test
  void get_sixteenCallersShareLoadDuringInvalidateIf() throws Exception {
    assertSixteenCallersShareLoadDuringInvalidation(
        cache -> cache.invalidateIf((key, value) -> true, TestReason.RELOAD));
  }

  @Test
  void get_sixteenCallersShareLoadDuringInvalidateAll() throws Exception {
    assertSixteenCallersShareLoadDuringInvalidation(TypedCache::invalidateAll);
  }

  @Test
  void get_startedAfterInvalidationDoesNotJoinOldInFlightLoad() throws Exception {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue oldValue = new TestValue(1, NOW.plusSeconds(60));
    TestValue newValue = new TestValue(2, NOW.plusSeconds(60));
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch releaseOldLoader = new CountDownLatch(1);
    AtomicInteger loadCount = new AtomicInteger();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TestValue> oldResult =
          executor.submit(
              () ->
                  cache.get(
                      "key",
                      key -> {
                        loadCount.incrementAndGet();
                        loaded.countDown();
                        await(releaseOldLoader, "释放旧加载结果");
                        return oldValue;
                      }));
      assertTrue(loaded.await(10, TimeUnit.SECONDS));
      cache.invalidateAll();

      Future<TestValue> newResult =
          executor.submit(
              () ->
                  cache.get(
                      "key",
                      key -> {
                        loadCount.incrementAndGet();
                        return newValue;
                      }));
      assertSame(newValue, newResult.get(10, TimeUnit.SECONDS), "失效后的新调用不得等待旧加载");
      releaseOldLoader.countDown();
      assertSame(oldValue, oldResult.get(10, TimeUnit.SECONDS));
      assertSame(newValue, cache.get("key", key -> new TestValue(3, NOW.plusSeconds(60))));
      assertEquals(2, loadCount.get());
    } finally {
      releaseOldLoader.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void invalidateIf_predicateWaitingForLoadDoesNotDeadlock() throws Exception {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue other = new TestValue(1, NOW.plusSeconds(60));
    TestValue loaded = new TestValue(2, NOW.plusSeconds(60));
    cache.get("other", key -> other);
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch releaseLoader = new CountDownLatch(1);
    CountDownLatch predicateEntered = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TestValue> loadResult =
          executor.submit(
              () ->
                  cache.get(
                      "key",
                      key -> {
                        loading.countDown();
                        await(releaseLoader, "释放 predicate 等待的加载");
                        return loaded;
                      }));
      assertTrue(loading.await(10, TimeUnit.SECONDS));
      Future<Integer> invalidation =
          executor.submit(
              () ->
                  cache.invalidateIf(
                      (key, value) -> {
                        predicateEntered.countDown();
                        try {
                          loadResult.get(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          throw new IllegalStateException("predicate 等待加载被中断", e);
                        } catch (java.util.concurrent.ExecutionException
                            | java.util.concurrent.TimeoutException e) {
                          throw new IllegalStateException("predicate 等待加载失败", e);
                        }
                        return true;
                      },
                      TestReason.RELOAD));
      assertTrue(predicateEntered.await(10, TimeUnit.SECONDS), "predicate 应在锁外开始执行");
      releaseLoader.countDown();

      assertSame(loaded, loadResult.get(10, TimeUnit.SECONDS), "加载不得被 predicate 阻塞");
      assertEquals(1, invalidation.get(10, TimeUnit.SECONDS), "失效不得被 predicate 阻塞");
      assertFalse(cache.containsKey("other"));
      assertFalse(cache.containsKey("key"), "失效前启动的加载结果不得写回");
    } finally {
      releaseLoader.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void get_expiredReadDoesNotRemoveNewerValue() throws Exception {
    assertExpiredReadDoesNotRemoveNewerValue(false);
  }

  @Test
  void containsKey_expiredReadDoesNotRemoveNewerValue() throws Exception {
    assertExpiredReadDoesNotRemoveNewerValue(true);
  }

  private static void assertExpiredReadDoesNotRemoveNewerValue(boolean containsKey)
      throws Exception {
    AtomicReference<Instant> currentTime = new AtomicReference<>(NOW.minusSeconds(10));
    Clock clock = mutableClock(currentTime);
    RecordingCache recordingCache =
        new RecordingCache(CaffeineTypedCache.buildCache(100, clock, Ticker.systemTicker()));
    TypedCache<String, TestValue> cache =
        new CaffeineTypedCache<>(recordingCache, clock, Ticker.systemTicker());
    TestValue expired = new TestValue(1, NOW.minusSeconds(1));
    TestValue fresh = new TestValue(2, NOW.plusSeconds(60));
    TestValue fallback = new TestValue(3, NOW.plusSeconds(60));
    cache.get("key", key -> expired);
    currentTime.set(NOW);
    recordingCache.pauseNextRead();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<TestValue> reading =
          executor.submit(
              () -> {
                if (containsKey) {
                  cache.containsKey("key");
                  return fresh;
                }
                return cache.get("key", key -> fallback);
              });
      assertTrue(recordingCache.readReturned.await(10, TimeUnit.SECONDS), "读取线程应已读到过期实例");
      recordingCache.put("key", fresh);
      recordingCache.releaseRead.countDown();

      assertSame(fresh, reading.get(10, TimeUnit.SECONDS), "过期读取不得删除并行写入的新值");
      assertSame(fresh, cache.get("key", key -> fallback));
      assertTrue(cache.containsKey("key"));
    } finally {
      recordingCache.releaseRead.countDown();
      executor.shutdownNow();
    }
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
    AtomicLong tickerTime = new AtomicLong();
    TypedCache<String, TestValue> cache =
        mutableBuilder(currentTime).ticker(tickerTime::get).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(5));

    assertFalse(cache.containsKey("missing"));
    cache.get("key", key -> value);
    assertTrue(cache.containsKey("key"));

    cache.invalidate("key", TestReason.RELOAD);
    assertFalse(cache.containsKey("key"));

    tickerTime.incrementAndGet();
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

  private static void assertLoadStartedBeforeInvalidationIsNotCached(
      Consumer<TypedCache<String, TestValue>> invalidation) throws Exception {
    TestValue oldValue = new TestValue(1, NOW.plusSeconds(60));
    TestValue newValue = new TestValue(2, NOW.plusSeconds(60));
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch invalidationStarted = new CountDownLatch(1);
    AtomicBoolean recordInvalidationTime = new AtomicBoolean();
    AtomicInteger loadCount = new AtomicInteger();
    Ticker ticker =
        () -> {
          if (recordInvalidationTime.get()) {
            invalidationStarted.countDown();
            return 1L;
          }
          return 0L;
        };
    Clock clock = Clock.fixed(NOW, ZoneId.of("UTC"));
    RecordingCache recordingCache =
        new RecordingCache(CaffeineTypedCache.buildCache(100, clock, ticker));
    TypedCache<String, TestValue> cache = new CaffeineTypedCache<>(recordingCache, clock, ticker);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TestValue> result =
          executor.submit(
              () ->
                  cache.get(
                      "key",
                      key -> {
                        loadCount.incrementAndGet();
                        loaded.countDown();
                        await(release, "释放加载结果");
                        return oldValue;
                      }));
      assertTrue(loaded.await(10, TimeUnit.SECONDS), "加载线程应已读取旧值");
      recordInvalidationTime.set(true);
      Future<?> invalidating =
          executor.submit(
              () -> {
                invalidation.accept(cache);
                return null;
              });
      assertTrue(invalidationStarted.await(10, TimeUnit.SECONDS), "失效应先记录单调计时时刻");
      invalidating.get(10, TimeUnit.SECONDS);
      release.countDown();

      assertSame(oldValue, result.get(10, TimeUnit.SECONDS), "本次调用仍应返回旧值");
      assertEquals(1, recordingCache.mappingResults.size(), "旧值必须经过缓存映射函数");
      assertNull(recordingCache.mappingResults.get(0), "失效前启动的加载不得把旧值交给 Caffeine 缓存");
      assertSame(
          newValue,
          cache.get(
              "key",
              key -> {
                loadCount.incrementAndGet();
                return newValue;
              }),
          "失效后再次读取必须重新加载");
      assertEquals(2, loadCount.get(), "失效前启动的旧值不得留在缓存中");
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  private static void assertSixteenCallersShareLoadDuringInvalidation(
      Consumer<TypedCache<String, TestValue>> invalidation) throws Exception {
    TypedCache<String, TestValue> cache = validBuilder().build();
    TestValue oldValue = new TestValue(1, NOW.plusSeconds(60));
    TestValue newValue = new TestValue(2, NOW.plusSeconds(60));
    int threadCount = 16;
    CountDownLatch ready = new CountDownLatch(threadCount);
    CountDownLatch entered = new CountDownLatch(threadCount);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger loadCount = new AtomicInteger();
    List<Thread> callers = new CopyOnWriteArrayList<>();
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    try {
      List<Future<TestValue>> results = new ArrayList<>();
      for (int i = 0; i < threadCount; i++) {
        results.add(
            executor.submit(
                () -> {
                  callers.add(Thread.currentThread());
                  ready.countDown();
                  start.await();
                  entered.countDown();
                  return cache.get(
                      "key",
                      key -> {
                        loadCount.incrementAndGet();
                        loaded.countDown();
                        await(release, "释放共享加载结果");
                        return oldValue;
                      });
                }));
      }
      assertTrue(ready.await(10, TimeUnit.SECONDS));
      start.countDown();
      assertTrue(entered.await(10, TimeUnit.SECONDS), "16 个调用应全部通过起跑闸门");
      assertTrue(loaded.await(10, TimeUnit.SECONDS));
      awaitAllCallersWaiting(callers);
      invalidation.accept(cache);
      release.countDown();

      for (Future<TestValue> result : results) {
        assertSame(oldValue, result.get(10, TimeUnit.SECONDS), "失效前启动的调用应复用同一次加载");
      }
      assertEquals(1, loadCount.get(), "16 个调用在失效期间只能加载一次");
      assertSame(
          newValue,
          cache.get(
              "key",
              key -> {
                loadCount.incrementAndGet();
                return newValue;
              }));
      assertEquals(2, loadCount.get(), "旧值不得留在缓存中");
    } finally {
      start.countDown();
      release.countDown();
      executor.shutdownNow();
    }
  }

  private static void awaitAllCallersWaiting(List<Thread> callers) throws InterruptedException {
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (System.nanoTime() < deadline) {
      boolean allWaiting = true;
      for (Thread caller : callers) {
        if (caller.getState() != Thread.State.WAITING
            && caller.getState() != Thread.State.TIMED_WAITING) {
          allWaiting = false;
          break;
        }
      }
      if (allWaiting) {
        return;
      }
      Thread.yield();
    }
    fail("16 个调用应在失效前全部进入等待");
  }

  private static void await(CountDownLatch latch, String timeoutMessage) {
    try {
      if (!latch.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException(timeoutMessage);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("等待被中断", e);
    }
  }

  private static final class RecordingCache implements Cache<String, TestValue> {
    private final Cache<String, TestValue> delegate;
    private final List<TestValue> mappingResults = new CopyOnWriteArrayList<>();
    private final AtomicBoolean pauseNextRead = new AtomicBoolean();
    private final CountDownLatch readReturned = new CountDownLatch(1);
    private final CountDownLatch releaseRead = new CountDownLatch(1);

    private RecordingCache(Cache<String, TestValue> delegate) {
      this.delegate = delegate;
    }

    private void pauseNextRead() {
      pauseNextRead.set(true);
    }

    @Override
    public TestValue get(
        String key, Function<? super String, ? extends TestValue> mappingFunction) {
      return delegate.get(
          key,
          k -> {
            TestValue value = mappingFunction.apply(k);
            mappingResults.add(value);
            return value;
          });
    }

    @Override
    public TestValue getIfPresent(String key) {
      TestValue value = delegate.getIfPresent(key);
      if (pauseNextRead.compareAndSet(true, false)) {
        readReturned.countDown();
        await(releaseRead, "恢复暂停的缓存读取");
      }
      return value;
    }

    @Override
    public Map<String, TestValue> getAllPresent(Iterable<? extends String> keys) {
      return delegate.getAllPresent(keys);
    }

    @Override
    public Map<String, TestValue> getAll(
        Iterable<? extends String> keys,
        Function<
                ? super Set<? extends String>, ? extends Map<? extends String, ? extends TestValue>>
            mappingFunction) {
      return delegate.getAll(keys, mappingFunction);
    }

    @Override
    public void put(String key, TestValue value) {
      delegate.put(key, value);
    }

    @Override
    public void putAll(Map<? extends String, ? extends TestValue> entries) {
      delegate.putAll(entries);
    }

    @Override
    public void invalidate(String key) {
      delegate.invalidate(key);
    }

    @Override
    public void invalidateAll(Iterable<? extends String> keys) {
      delegate.invalidateAll(keys);
    }

    @Override
    public void invalidateAll() {
      delegate.invalidateAll();
    }

    @Override
    public long estimatedSize() {
      return delegate.estimatedSize();
    }

    @Override
    public CacheStats stats() {
      return delegate.stats();
    }

    @Override
    public ConcurrentMap<String, TestValue> asMap() {
      return delegate.asMap();
    }

    @Override
    public void cleanUp() {
      delegate.cleanUp();
    }

    @Override
    public Policy<String, TestValue> policy() {
      return delegate.policy();
    }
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
    Clock clock = mutableClock(currentTime);
    return TypedCacheBuilder.<String, TestValue>create()
        .maximumSize(100)
        .clock(clock)
        .ticker(() -> Duration.between(NOW, currentTime.get()).toNanos());
  }

  private static Clock mutableClock(AtomicReference<Instant> currentTime) {
    return new Clock() {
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
