/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import com.github.benmanes.caffeine.cache.Ticker;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import com.wxcount.common.exception.SystemException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.distribution.HistogramSnapshot;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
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
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CaffeineTypedCacheTest {

  private static final Instant NOW = Instant.parse("2026-12-18T00:00:00Z");
  private static final String METRIC_PREFIX = "test.cache";

  @Test
  void metrics_recordsMissHitStoredLoadAndEntryCount() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));

    assertSame(value, cache.get("key", key -> value));
    assertSame(value, cache.get("key", key -> new TestValue(2, NOW.plusSeconds(60))));
    assertTrue(cache.containsKey("key"));
    assertFalse(cache.containsKey("missing"));

    assertEquals(1.0, counter(registry, "requests", "result", "miss"));
    assertEquals(1.0, counter(registry, "requests", "result", "hit"));
    assertEquals(1.0, counter(registry, "loads", "outcome", "stored"));
    assertEquals(0.0, counter(registry, "loads", "outcome", "not_found"));
    assertEquals(0.0, counter(registry, "loads", "outcome", "discarded"));
    assertEquals(0.0, counter(registry, "loads", "outcome", "failed"));
    assertEquals(0.0, registry.get(METRIC_PREFIX + ".loads.merged").functionCounter().count());
    assertEquals(1.0, registry.get(METRIC_PREFIX + ".entries").gauge().value());
    assertEquals(
        1L, registry.get(METRIC_PREFIX + ".load.latency").tag("outcome", "stored").timer().count());
  }

  @Test
  void metrics_recordsNotFoundLoad() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();

    assertNull(cache.get("key", key -> null));

    assertEquals(1.0, counter(registry, "requests", "result", "miss"));
    assertEquals(1.0, counter(registry, "loads", "outcome", "not_found"));
    assertEquals(
        1L,
        registry.get(METRIC_PREFIX + ".load.latency").tag("outcome", "not_found").timer().count());
    assertEquals(0.0, registry.get(METRIC_PREFIX + ".entries").gauge().value());
  }

  @Test
  void metrics_recordsFailedLoadAndPropagatesFailure() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    RuntimeException failure = new RuntimeException("加载失败");

    assertSame(
        failure,
        assertThrows(
            RuntimeException.class,
            () ->
                cache.get(
                    "key",
                    key -> {
                      throw failure;
                    })));

    assertEquals(1.0, counter(registry, "loads", "outcome", "failed"));
    assertEquals(
        1L, registry.get(METRIC_PREFIX + ".load.latency").tag("outcome", "failed").timer().count());
    assertEquals(0.0, registry.get(METRIC_PREFIX + ".loads.merged").functionCounter().count());
  }

  @Test
  void metrics_loaderFailureCompletesFutureBeforeRecordingMetrics() throws Exception {
    RuntimeException loaderFailure = new RuntimeException("加载失败");
    RuntimeException metricsFailure = new RuntimeException("指标记录失败");
    FailingCounterRegistry registry =
        new FailingCounterRegistry(
            METRIC_PREFIX + ".loads", "failed", failingCounter(metricsFailure));
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Function<String, TestValue> loader =
        key -> {
          loading.countDown();
          await(release, "释放会失败的共享加载");
          throw loaderFailure;
        };
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TestValue> creator = executor.submit(() -> cache.get("key", loader));
      assertTrue(loading.await(10, TimeUnit.SECONDS));
      Future<TestValue> waiter = executor.submit(() -> cache.get("key", loader));
      awaitMissCount(registry, 2);
      release.countDown();

      ExecutionException creatorError =
          assertThrows(ExecutionException.class, () -> creator.get(10, TimeUnit.SECONDS));
      ExecutionException waiterError =
          assertThrows(ExecutionException.class, () -> waiter.get(10, TimeUnit.SECONDS));
      assertSame(loaderFailure, creatorError.getCause());
      assertSame(loaderFailure, waiterError.getCause());
      assertTrue(List.of(loaderFailure.getSuppressed()).contains(metricsFailure));
      assertEquals(1.0, registry.get(METRIC_PREFIX + ".loads.merged").functionCounter().count());
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void metrics_failureHelpersHandleSelfSuppressionAndSuccessfulTimer() {
    RuntimeException failure = new RuntimeException("加载与指标同时失败");
    FailingCounterRegistry registry =
        new FailingCounterRegistry(METRIC_PREFIX + ".loads", "failed", failingCounter(failure));
    CacheMetrics metrics =
        CacheMetrics.create(
            Caffeine.newBuilder().build(), METRIC_PREFIX, registry, TestReason.class);

    metrics.recordLoadAfterFailure(failure, System.nanoTime());

    assertEquals(0, failure.getSuppressed().length);

    SimpleMeterRegistry timerRegistry = new SimpleMeterRegistry();
    CacheMetrics timerMetrics =
        CacheMetrics.create(
            Caffeine.newBuilder().build(), METRIC_PREFIX, timerRegistry, TestReason.class);
    RuntimeException primaryFailure = new RuntimeException("主异常");

    timerMetrics.recordInvalidationLatencyAfterFailure(primaryFailure, System.nanoTime());

    assertEquals(0, primaryFailure.getSuppressed().length);
    assertEquals(1L, timerRegistry.get(METRIC_PREFIX + ".invalidate.latency").timer().count());
  }

  @Test
  void get_cacheWriteFailureCompletesFlightAndAllowsRetry() {
    RecordingCache delegate = new RecordingCache(Caffeine.newBuilder().build());
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    CacheMetrics metrics = CacheMetrics.create(delegate, METRIC_PREFIX, registry, TestReason.class);
    CaffeineTypedCache<String, TestValue> cache =
        new CaffeineTypedCache<>(
            delegate, Clock.fixed(NOW, ZoneId.of("UTC")), Ticker.systemTicker(), metrics);
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    RuntimeException writeFailure = new RuntimeException("缓存写入失败");
    delegate.failNextWrite(writeFailure);

    assertSame(
        writeFailure, assertThrows(RuntimeException.class, () -> cache.get("key", key -> value)));
    assertEquals(1.0, counter(registry, "loads", "outcome", "failed"));
    assertFalse(cache.containsKey("key"));

    assertSame(value, cache.get("key", key -> value));
    assertEquals(1.0, counter(registry, "loads", "outcome", "stored"));
  }

  @Test
  void invalidate_cacheFailuresArePropagatedAfterRecordingLatency() {
    RecordingCache delegate = new RecordingCache(Caffeine.newBuilder().build());
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    CacheMetrics metrics = CacheMetrics.create(delegate, METRIC_PREFIX, registry, TestReason.class);
    CaffeineTypedCache<String, TestValue> cache =
        new CaffeineTypedCache<>(
            delegate, Clock.fixed(NOW, ZoneId.of("UTC")), Ticker.systemTicker(), metrics);
    cache.get("key", key -> new TestValue(1, NOW.plusSeconds(60)));
    RuntimeException invalidateFailure = new RuntimeException("条目失效失败");
    RuntimeException invalidateAllFailure = new RuntimeException("全部失效失败");

    delegate.failNextInvalidation(invalidateFailure);
    assertSame(
        invalidateFailure,
        assertThrows(RuntimeException.class, () -> cache.invalidate("key", TestReason.RELOAD)));

    delegate.failNextInvalidationAll(invalidateAllFailure);
    assertSame(invalidateAllFailure, assertThrows(RuntimeException.class, cache::invalidateAll));

    assertEquals(2L, registry.get(METRIC_PREFIX + ".invalidate.latency").timer().count());
  }

  @Test
  void get_waitingCallerReceivesOriginalError() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    AssertionError loaderFailure = new AssertionError("加载失败");
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Function<String, TestValue> loader =
        key -> {
          loading.countDown();
          await(release, "释放会失败的共享加载");
          throw loaderFailure;
        };
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TestValue> creator = executor.submit(() -> cache.get("key", loader));
      assertTrue(loading.await(10, TimeUnit.SECONDS));
      Future<TestValue> waiter = executor.submit(() -> cache.get("key", loader));
      awaitMissCount(registry, 2);
      release.countDown();

      ExecutionException creatorError =
          assertThrows(ExecutionException.class, () -> creator.get(10, TimeUnit.SECONDS));
      ExecutionException waiterError =
          assertThrows(ExecutionException.class, () -> waiter.get(10, TimeUnit.SECONDS));
      assertSame(loaderFailure, creatorError.getCause());
      assertSame(loaderFailure, waiterError.getCause());
      assertEquals(1.0, counter(registry, "loads", "outcome", "failed"));
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void await_rethrowsCompletionExceptionForNonRuntimeCause() throws Exception {
    TypedCache<String, TestValue> cache = validBuilder().build();
    Class<?> flightType = Class.forName(CaffeineTypedCache.class.getName() + "$InFlight");
    Constructor<?> constructor = flightType.getDeclaredConstructor();
    constructor.setAccessible(true);
    Object flight = constructor.newInstance();
    Field resultField = flightType.getDeclaredField("result");
    resultField.setAccessible(true);
    @SuppressWarnings("unchecked")
    CompletableFuture<Object> result = (CompletableFuture<Object>) resultField.get(flight);
    Exception checkedFailure = new Exception("已检查异常");
    result.completeExceptionally(checkedFailure);
    Method await = CaffeineTypedCache.class.getDeclaredMethod("await", flightType);
    await.setAccessible(true);

    InvocationTargetException thrown =
        assertThrows(InvocationTargetException.class, () -> await.invoke(cache, flight));

    assertTrue(thrown.getCause() instanceof CompletionException);
    assertSame(checkedFailure, thrown.getCause().getCause());
  }

  @Test
  void metrics_missCounterFailureDoesNotIncreaseInternalMisses() {
    RuntimeException metricsFailure = new RuntimeException("miss 指标记录失败");
    FailingCounterRegistry registry =
        new FailingCounterRegistry(
            METRIC_PREFIX + ".requests", "miss", failingCounter(metricsFailure));
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();

    assertSame(
        metricsFailure,
        assertThrows(
            RuntimeException.class,
            () -> cache.get("key", key -> new TestValue(1, NOW.plusSeconds(60)))));
    assertEquals(0.0, registry.get(METRIC_PREFIX + ".loads.merged").functionCounter().count());
  }

  @Test
  void metrics_requestFailureAfterFlightRegistrationDoesNotPoisonNextGet() throws Exception {
    RuntimeException metricsFailure = new RuntimeException("miss 指标记录失败");
    RecoveringCounterRegistry registry =
        new RecoveringCounterRegistry(
            METRIC_PREFIX + ".requests", "miss", metricsFailure, 1, null, null);
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    AtomicInteger loadCount = new AtomicInteger();
    Function<String, TestValue> loader =
        key -> {
          loadCount.incrementAndGet();
          return value;
        };

    assertSame(
        metricsFailure, assertThrows(RuntimeException.class, () -> cache.get("key", loader)));
    assertEquals(0, loadCount.get(), "request 指标失败时不得执行 loader");
    assertEquals(0.0, registry.get(METRIC_PREFIX + ".loads.merged").functionCounter().count());

    ExecutorService executor = newDaemonFixedThreadPool(1);
    try {
      Future<TestValue> retry = executor.submit(() -> cache.get("key", loader));
      assertSame(value, retry.get(2, TimeUnit.SECONDS));
      assertEquals(1, loadCount.get());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void metrics_requestFailureAfterFlightRegistrationCompletesWaitingCallers() throws Exception {
    RuntimeException metricsFailure = new RuntimeException("miss 指标记录失败");
    CountDownLatch firstIncrementEntered = new CountDownLatch(1);
    CountDownLatch releaseFirstIncrement = new CountDownLatch(1);
    RecoveringCounterRegistry registry =
        new RecoveringCounterRegistry(
            METRIC_PREFIX + ".requests",
            "miss",
            metricsFailure,
            1,
            firstIncrementEntered,
            releaseFirstIncrement);
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    AtomicInteger loadCount = new AtomicInteger();
    Function<String, TestValue> loader =
        key -> {
          loadCount.incrementAndGet();
          return value;
        };
    ExecutorService executor = newDaemonFixedThreadPool(2);
    try {
      Future<TestValue> creator = executor.submit(() -> cache.get("key", loader));
      assertTrue(firstIncrementEntered.await(10, TimeUnit.SECONDS));
      Future<TestValue> waiter = executor.submit(() -> cache.get("key", loader));
      awaitMissCount(registry, 1);
      releaseFirstIncrement.countDown();

      ExecutionException creatorError =
          assertThrows(ExecutionException.class, () -> creator.get(2, TimeUnit.SECONDS));
      ExecutionException waiterError =
          assertThrows(ExecutionException.class, () -> waiter.get(2, TimeUnit.SECONDS));
      assertSame(metricsFailure, creatorError.getCause());
      assertSame(metricsFailure, waiterError.getCause());
      assertEquals(0, loadCount.get(), "request 指标失败时不得执行 loader");

      Future<TestValue> retry = executor.submit(() -> cache.get("key", loader));
      assertSame(value, retry.get(2, TimeUnit.SECONDS));
      assertEquals(1, loadCount.get());
    } finally {
      releaseFirstIncrement.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void metrics_recordsLoadDiscardedByInvalidation() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    AtomicLong tickerTime = new AtomicLong();
    TypedCache<String, TestValue> cache =
        TypedCacheBuilder.<String, TestValue>create()
            .maximumSize(100)
            .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
            .ticker(tickerTime::get)
            .metrics(METRIC_PREFIX, registry, TestReason.class)
            .build();
    TestValue oldValue = new TestValue(1, NOW.plusSeconds(60));
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<TestValue> result =
          executor.submit(
              () ->
                  cache.get(
                      "key",
                      key -> {
                        loaded.countDown();
                        await(release, "释放失效前启动的加载结果");
                        return oldValue;
                      }));
      assertTrue(loaded.await(10, TimeUnit.SECONDS));
      tickerTime.set(1L);
      cache.invalidate("key", TestReason.RELOAD);
      release.countDown();

      assertSame(oldValue, result.get(10, TimeUnit.SECONDS));
      assertEquals(1.0, counter(registry, "loads", "outcome", "discarded"));
      assertEquals(
          1L,
          registry
              .get(METRIC_PREFIX + ".load.latency")
              .tag("outcome", "discarded")
              .timer()
              .count());
      assertEquals(0.0, registry.get(METRIC_PREFIX + ".entries").gauge().value());
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void metrics_countsFifteenMergedLoadsForSixteenConcurrentMisses() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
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
          await(release, "释放并发加载结果");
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
      assertTrue(ready.await(10, TimeUnit.SECONDS));
      start.countDown();
      assertTrue(loading.await(10, TimeUnit.SECONDS));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (counter(registry, "requests", "result", "miss") < threadCount
          && System.nanoTime() < deadline) {
        Thread.yield();
      }
      assertEquals(
          (double) threadCount,
          counter(registry, "requests", "result", "miss"),
          "释放加载结果前，16 个调用应全部完成未命中登记");
      release.countDown();
      for (Future<TestValue> result : results) {
        assertSame(value, result.get(10, TimeUnit.SECONDS));
      }

      assertEquals(1, loadCount.get());
      assertEquals(16.0, counter(registry, "requests", "result", "miss"));
      assertEquals(15.0, registry.get(METRIC_PREFIX + ".loads.merged").functionCounter().count());
    } finally {
      start.countDown();
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void metrics_recordsOnlyExplicitInvalidationsAndTheirLatency() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    cache.get("first", key -> value);
    cache.get("second", key -> value);

    cache.invalidate("first", TestReason.RELOAD);
    assertEquals(1.0, counter(registry, "invalidations", "reason", "reload"));
    assertEquals(
        1, cache.invalidateIf((key, cachedValue) -> "second".equals(key), TestReason.RELOAD));
    assertEquals(2.0, counter(registry, "invalidations", "reason", "reload"));
    assertEquals(2L, registry.get(METRIC_PREFIX + ".invalidate.latency").timer().count());

    cache.invalidateAll();
    assertEquals(2.0, counter(registry, "invalidations", "reason", "reload"));
    assertEquals(3L, registry.get(METRIC_PREFIX + ".invalidate.latency").timer().count());

    cache.invalidate("second", TestReason.RELOAD);
    assertEquals(3.0, counter(registry, "invalidations", "reason", "reload"));
    assertEquals(4L, registry.get(METRIC_PREFIX + ".invalidate.latency").timer().count());
  }

  @Test
  void metrics_registersExactlyDesignedMeterIdsAndSafeTagsBeforeInvalidation() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();

    Set<Meter.Id> actual =
        registry.getMeters().stream().map(Meter::getId).collect(Collectors.toSet());
    Set<Meter.Id> expected = expectedMeterIds();
    assertEquals(expected, actual);
    assertTrue(
        registry.getMeters().stream()
            .filter(meter -> meter.getId().getName().equals(METRIC_PREFIX + ".invalidations"))
            .allMatch(meter -> meter.getId().getTag("reason") != null));
    for (Meter meter : registry.getMeters()) {
      for (Tag tag : meter.getId().getTags()) {
        assertTrue(Set.of("result", "outcome", "reason").contains(tag.getKey()), tag.toString());
        assertTrue(
            Set.of("hit", "miss", "stored", "not_found", "discarded", "failed", "reload", "logout")
                .contains(tag.getValue()),
            tag.toString());
      }
    }

    cache.invalidate("key", TestReason.RELOAD);
    assertEquals(1.0, counter(registry, "invalidations", "reason", "reload"));
    assertEquals(0.0, counter(registry, "invalidations", "reason", "logout"));
  }

  @Test
  void metrics_rejectsNullInvalidationReasonTypeBeforeRegisteringMeters() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCacheBuilder<String, TestValue> builder =
        TypedCacheBuilder.<String, TestValue>create()
            .maximumSize(100)
            .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
            .ticker(Ticker.systemTicker())
            .metrics(METRIC_PREFIX, registry, null);

    SystemException thrown = assertThrows(SystemException.class, builder::build);

    assertEquals("invalidationReasonType 必须设置", thrown.getMessage());
    assertTrue(registry.getMeters().isEmpty());
  }

  @Test
  void metrics_rejectsEmptyInvalidationReasonTypeBeforeRegisteringMeters() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCacheBuilder<String, TestValue> builder =
        TypedCacheBuilder.<String, TestValue>create()
            .maximumSize(100)
            .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
            .ticker(Ticker.systemTicker())
            .metrics(METRIC_PREFIX, registry, EmptyReason.class);

    SystemException thrown = assertThrows(SystemException.class, builder::build);

    assertEquals("invalidationReasonType 必须至少包含一个枚举常量", thrown.getMessage());
    assertTrue(registry.getMeters().isEmpty());
  }

  @Test
  void metrics_rejectsForeignReasonBeforeModifyingCacheOrMeters() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    cache.get("key", key -> value);
    Set<Meter.Id> before = meterIds(registry);
    AtomicBoolean predicateCalled = new AtomicBoolean();

    assertThrows(SystemException.class, () -> cache.invalidate("key", ForeignReason.OTHER));
    assertThrows(
        SystemException.class,
        () ->
            cache.invalidateIf(
                (key, cachedValue) -> {
                  predicateCalled.set(true);
                  return true;
                },
                ForeignReason.OTHER));

    assertFalse(predicateCalled.get());
    assertTrue(cache.containsKey("key"));
    assertEquals(before, meterIds(registry));
    assertEquals(0L, registry.get(METRIC_PREFIX + ".invalidate.latency").timer().count());
  }

  @Test
  void metrics_rejectsNullReasonBeforeModifyingCacheOrMeters() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    TestValue value = new TestValue(1, NOW.plusSeconds(60));
    cache.get("key", key -> value);
    Set<Meter.Id> before = meterIds(registry);
    AtomicBoolean predicateCalled = new AtomicBoolean();

    assertThrows(SystemException.class, () -> cache.invalidate("key", null));
    assertThrows(
        SystemException.class,
        () ->
            cache.invalidateIf(
                (key, cachedValue) -> {
                  predicateCalled.set(true);
                  return true;
                },
                null));

    assertFalse(predicateCalled.get());
    assertTrue(cache.containsKey("key"));
    assertEquals(before, meterIds(registry));
    assertEquals(0L, registry.get(METRIC_PREFIX + ".invalidate.latency").timer().count());
  }

  @Test
  void metrics_invalidateIfPreservesPredicateFailureWhenTimerAlsoFails() {
    RuntimeException predicateFailure = new RuntimeException("predicate 失败");
    RuntimeException metricsFailure = new RuntimeException("失效耗时指标失败");
    Timer timer = failingTimer(metricsFailure);
    FailingTimerRegistry registry =
        new FailingTimerRegistry(METRIC_PREFIX + ".invalidate.latency", timer);
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    cache.get("key", key -> new TestValue(1, NOW.plusSeconds(60)));

    RuntimeException thrown =
        assertThrows(
            RuntimeException.class,
            () ->
                cache.invalidateIf(
                    (key, value) -> {
                      throw predicateFailure;
                    },
                    TestReason.RELOAD));

    assertSame(predicateFailure, thrown);
    assertTrue(List.of(thrown.getSuppressed()).contains(metricsFailure));
    assertSame(
        metricsFailure,
        assertThrows(RuntimeException.class, () -> cache.invalidate("key", TestReason.RELOAD)));
  }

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
            TypedCacheBuilder.buildCache(100, Clock.fixed(NOW, ZoneId.of("UTC")), ticker));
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
        new RecordingCache(TypedCacheBuilder.buildCache(100, clock, Ticker.systemTicker()));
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
        new RecordingCache(TypedCacheBuilder.buildCache(100, clock, ticker));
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
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TypedCache<String, TestValue> cache = metricsBuilder(registry).build();
    TestValue oldValue = new TestValue(1, NOW.plusSeconds(60));
    TestValue newValue = new TestValue(2, NOW.plusSeconds(60));
    int threadCount = 16;
    CountDownLatch ready = new CountDownLatch(threadCount);
    CountDownLatch entered = new CountDownLatch(threadCount);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger loadCount = new AtomicInteger();
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    try {
      List<Future<TestValue>> results = new ArrayList<>();
      for (int i = 0; i < threadCount; i++) {
        results.add(
            executor.submit(
                () -> {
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
      awaitMissCount(registry, threadCount);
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
    private final AtomicReference<RuntimeException> writeFailure = new AtomicReference<>();
    private final AtomicReference<RuntimeException> invalidationFailure = new AtomicReference<>();
    private final AtomicReference<RuntimeException> invalidateAllFailure = new AtomicReference<>();

    private RecordingCache(Cache<String, TestValue> delegate) {
      this.delegate = delegate;
    }

    private void pauseNextRead() {
      pauseNextRead.set(true);
    }

    private void failNextWrite(RuntimeException failure) {
      writeFailure.set(failure);
    }

    private void failNextInvalidation(RuntimeException failure) {
      invalidationFailure.set(failure);
    }

    private void failNextInvalidationAll(RuntimeException failure) {
      invalidateAllFailure.set(failure);
    }

    @Override
    public TestValue get(
        String key, Function<? super String, ? extends TestValue> mappingFunction) {
      return delegate.get(
          key,
          k -> {
            TestValue value = mappingFunction.apply(k);
            mappingResults.add(value);
            RuntimeException failure = writeFailure.getAndSet(null);
            if (value != null && failure != null) {
              throw failure;
            }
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
      RuntimeException failure = invalidationFailure.getAndSet(null);
      if (failure != null) {
        throw failure;
      }
      delegate.invalidate(key);
    }

    @Override
    public void invalidateAll(Iterable<? extends String> keys) {
      delegate.invalidateAll(keys);
    }

    @Override
    public void invalidateAll() {
      RuntimeException failure = invalidateAllFailure.getAndSet(null);
      if (failure != null) {
        throw failure;
      }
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

  private static Set<Meter.Id> expectedMeterIds() {
    Set<Meter.Id> expected = new HashSet<>();
    expected.add(meterId("requests", Meter.Type.COUNTER, "result", "hit"));
    expected.add(meterId("requests", Meter.Type.COUNTER, "result", "miss"));
    for (String outcome : List.of("stored", "not_found", "discarded", "failed")) {
      expected.add(meterId("loads", Meter.Type.COUNTER, "outcome", outcome));
      expected.add(meterId("load.latency", Meter.Type.TIMER, "outcome", outcome));
    }
    expected.add(meterId("loads.merged", Meter.Type.COUNTER));
    for (TestReason reason : TestReason.values()) {
      expected.add(
          meterId(
              "invalidations",
              Meter.Type.COUNTER,
              "reason",
              reason.name().toLowerCase(Locale.ROOT)));
    }
    expected.add(meterId("invalidate.latency", Meter.Type.TIMER));
    expected.add(meterId("entries", Meter.Type.GAUGE));
    return expected;
  }

  private static Meter.Id meterId(String suffix, Meter.Type type, String... tags) {
    return new Meter.Id(METRIC_PREFIX + "." + suffix, Tags.of(tags), null, null, type);
  }

  private static double counter(
      MeterRegistry registry, String suffix, String tagName, String tagValue) {
    return registry.get(METRIC_PREFIX + "." + suffix).tag(tagName, tagValue).counter().count();
  }

  private static TypedCacheBuilder<String, TestValue> metricsBuilder(MeterRegistry registry) {
    return TypedCacheBuilder.<String, TestValue>create()
        .maximumSize(100)
        .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
        .ticker(Ticker.systemTicker())
        .metrics(METRIC_PREFIX, registry, TestReason.class);
  }

  private static void awaitMissCount(MeterRegistry registry, int expected) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (counter(registry, "requests", "result", "miss") < expected
        && System.nanoTime() < deadline) {
      Thread.yield();
    }
    assertEquals(
        (double) expected,
        counter(registry, "requests", "result", "miss"),
        "释放加载结果前，所有调用应已完成未命中登记");
  }

  private static Timer failingTimer(RuntimeException failure) {
    return new Timer() {
      @Override
      public void record(long amount, TimeUnit unit) {
        throw failure;
      }

      @Override
      public <T> T record(Supplier<T> supplier) {
        throw failure;
      }

      @Override
      public <T> T recordCallable(Callable<T> callable) {
        throw failure;
      }

      @Override
      public void record(Runnable runnable) {
        throw failure;
      }

      @Override
      public long count() {
        return 0L;
      }

      @Override
      public double totalTime(TimeUnit unit) {
        return 0.0;
      }

      @Override
      public double max(TimeUnit unit) {
        return 0.0;
      }

      @Override
      public TimeUnit baseTimeUnit() {
        return TimeUnit.NANOSECONDS;
      }

      @Override
      public HistogramSnapshot takeSnapshot() {
        throw new UnsupportedOperationException();
      }

      @Override
      public Meter.Id getId() {
        return new Meter.Id("failed-timer", Tags.empty(), null, null, Meter.Type.TIMER);
      }

      @Override
      public Iterable<Measurement> measure() {
        throw new UnsupportedOperationException();
      }
    };
  }

  private static Counter failingCounter(RuntimeException failure) {
    return new Counter() {
      @Override
      public void increment(double amount) {
        throw failure;
      }

      @Override
      public double count() {
        return 0.0;
      }

      @Override
      public Meter.Id getId() {
        return new Meter.Id("failed-counter", Tags.empty(), null, null, Meter.Type.COUNTER);
      }
    };
  }

  private static final class FailingCounterRegistry extends SimpleMeterRegistry {
    private final String counterName;
    private final String tagValue;
    private final Counter counter;

    private FailingCounterRegistry(String counterName, String tagValue, Counter counter) {
      this.counterName = counterName;
      this.tagValue = tagValue;
      this.counter = counter;
    }

    @Override
    public Counter counter(String name, String... tags) {
      if (counterName.equals(name) && tags.length == 2 && tagValue.equals(tags[1])) {
        return counter;
      }
      return super.counter(name, tags);
    }
  }

  private static Set<Meter.Id> meterIds(MeterRegistry registry) {
    return registry.getMeters().stream().map(Meter::getId).collect(Collectors.toSet());
  }

  private static ExecutorService newDaemonFixedThreadPool(int threadCount) {
    return Executors.newFixedThreadPool(
        threadCount,
        runnable -> {
          Thread thread = new Thread(runnable);
          thread.setDaemon(true);
          return thread;
        });
  }

  private static final class RecoveringCounterRegistry extends SimpleMeterRegistry {
    private final String counterName;
    private final String tagValue;
    private final RuntimeException failure;
    private final AtomicInteger failuresRemaining;
    private final CountDownLatch firstIncrementEntered;
    private final CountDownLatch releaseFirstIncrement;

    private RecoveringCounterRegistry(
        String counterName,
        String tagValue,
        RuntimeException failure,
        int failures,
        CountDownLatch firstIncrementEntered,
        CountDownLatch releaseFirstIncrement) {
      this.counterName = counterName;
      this.tagValue = tagValue;
      this.failure = failure;
      this.failuresRemaining = new AtomicInteger(failures);
      this.firstIncrementEntered = firstIncrementEntered;
      this.releaseFirstIncrement = releaseFirstIncrement;
    }

    @Override
    public Counter counter(String name, String... tags) {
      if (!counterName.equals(name) || tags.length != 2 || !tagValue.equals(tags[1])) {
        return super.counter(name, tags);
      }
      Counter delegate = super.counter(name, tags);
      return new Counter() {
        @Override
        public void increment(double amount) {
          if (failuresRemaining.getAndDecrement() > 0) {
            if (firstIncrementEntered != null) {
              firstIncrementEntered.countDown();
              await(releaseFirstIncrement, "释放第一次 miss 指标更新");
            }
            throw failure;
          }
          delegate.increment(amount);
        }

        @Override
        public double count() {
          return delegate.count();
        }

        @Override
        public Meter.Id getId() {
          return delegate.getId();
        }
      };
    }
  }

  private static final class FailingTimerRegistry extends SimpleMeterRegistry {
    private final String timerName;
    private final Timer timer;

    private FailingTimerRegistry(String timerName, Timer timer) {
      this.timerName = timerName;
      this.timer = timer;
    }

    @Override
    public Timer timer(String name, String... tags) {
      if (timerName.equals(name)) {
        return timer;
      }
      return super.timer(name, tags);
    }
  }

  private static TypedCacheBuilder<String, TestValue> validBuilder() {
    return TypedCacheBuilder.<String, TestValue>create()
        .maximumSize(100)
        .clock(Clock.fixed(NOW, ZoneId.of("UTC")))
        .ticker(Ticker.systemTicker());
  }

  private record TestValue(long id, Instant expiresAt) implements ExpiringCacheValue {}

  private enum TestReason {
    RELOAD,
    LOGOUT
  }

  private enum ForeignReason {
    OTHER
  }

  private enum EmptyReason {}
}
