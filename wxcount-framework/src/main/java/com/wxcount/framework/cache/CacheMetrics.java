/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.SystemException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

final class CacheMetrics {
  private final MeterRegistry registry;
  private final String metricPrefix;
  private final Class<? extends Enum<?>> invalidationReasonType;

  private final Counter hitRequestCounter;

  private final Counter missRequestCounter;

  private final ConcurrentMap<String, Counter> loadCounters = new ConcurrentHashMap<>();

  private final ConcurrentMap<String, Timer> loadTimers = new ConcurrentHashMap<>();

  private final Timer invalidateLatencyTimer;

  private final ConcurrentMap<String, Counter> invalidationCounters = new ConcurrentHashMap<>();

  private final AtomicLong misses = new AtomicLong();

  private final AtomicLong loadsExecuted = new AtomicLong();

  static CacheMetrics create(
      Cache<?, ?> cache,
      String metricPrefix,
      MeterRegistry registry,
      Class<? extends Enum<?>> invalidationReasonType) {
    if (metricPrefix == null) {
      return null;
    }
    return new CacheMetrics(cache, metricPrefix, registry, invalidationReasonType);
  }

  private static Enum<?>[] validateInvalidationReasonType(
      Class<? extends Enum<?>> invalidationReasonType) {
    if (invalidationReasonType == null) {
      throw new SystemException(SystemErrorCode.ILLEGAL_STATE, "invalidationReasonType 必须设置");
    }
    Enum<?>[] reasons = invalidationReasonType.getEnumConstants();
    if (reasons == null || reasons.length == 0) {
      throw new SystemException(
          SystemErrorCode.ILLEGAL_STATE, "invalidationReasonType 必须至少包含一个枚举常量");
    }
    return reasons;
  }

  private CacheMetrics(
      Cache<?, ?> cache,
      String metricPrefix,
      MeterRegistry registry,
      Class<? extends Enum<?>> invalidationReasonType) {
    Enum<?>[] reasons = validateInvalidationReasonType(invalidationReasonType);
    this.registry = registry;
    this.metricPrefix = metricPrefix;
    this.invalidationReasonType = invalidationReasonType;

    this.hitRequestCounter = registry.counter(metricPrefix + ".requests", "result", "hit");
    this.missRequestCounter = registry.counter(metricPrefix + ".requests", "result", "miss");
    for (String outcome : new String[] {"stored", "not_found", "discarded", "failed"}) {
      loadCounters.put(outcome, registry.counter(metricPrefix + ".loads", "outcome", outcome));
      loadTimers.put(outcome, registry.timer(metricPrefix + ".load.latency", "outcome", outcome));
    }
    FunctionCounter.builder(
            metricPrefix + ".loads.merged",
            this,
            metrics -> metrics.misses.get() - metrics.loadsExecuted.get())
        .register(registry);
    for (Enum<?> reason : reasons) {
      String reasonTag = reason.name().toLowerCase(Locale.ROOT);
      invalidationCounters.put(
          reasonTag, registry.counter(metricPrefix + ".invalidations", "reason", reasonTag));
    }
    this.invalidateLatencyTimer = registry.timer(metricPrefix + ".invalidate.latency");
    Gauge.builder(metricPrefix + ".entries", cache, Cache::estimatedSize).register(registry);
  }

  long startLoad() {
    loadsExecuted.incrementAndGet();
    return System.nanoTime();
  }

  void recordRequest(boolean hit) {
    if (hit) {
      hitRequestCounter.increment();
    } else {
      missRequestCounter.increment();
      misses.incrementAndGet();
    }
  }

  void recordLoad(String outcome, long startedNanos) {
    loadCounter(outcome).increment();
    loadTimer(outcome).record(Duration.ofNanos(System.nanoTime() - startedNanos));
  }

  void recordLoadAfterFailure(Throwable failure, long startedNanos) {
    try {
      recordLoad("failed", startedNanos);
    } catch (RuntimeException | Error metricsFailure) {
      tryAddSuppressed(failure, metricsFailure);
    }
  }

  private static boolean tryAddSuppressed(Throwable failure, Throwable metricsFailure) {
    try {
      failure.addSuppressed(metricsFailure);
      return true;
    } catch (IllegalArgumentException selfSuppression) {
      return false;
    }
  }

  long startInvalidation() {
    return System.nanoTime();
  }

  void recordInvalidationLatency(long startedNanos) {
    invalidateLatencyTimer.record(Duration.ofNanos(System.nanoTime() - startedNanos));
  }

  void recordInvalidationLatencyAfterFailure(Throwable failure, long startedNanos) {
    try {
      recordInvalidationLatency(startedNanos);
    } catch (RuntimeException | Error metricsFailure) {
      tryAddSuppressed(failure, metricsFailure);
    }
  }

  void validateInvalidationReason(Enum<?> reason) {
    if (reason == null || !reason.getDeclaringClass().equals(invalidationReasonType)) {
      throw new SystemException(SystemErrorCode.ILLEGAL_STATE, "reason 不能为空且必须属于配置的失效原因枚举");
    }
  }

  void recordInvalidation(Enum<?> reason) {
    invalidationCounters.get(reason.name().toLowerCase(Locale.ROOT)).increment();
  }

  private Counter loadCounter(String outcome) {
    return loadCounters.computeIfAbsent(
        outcome, key -> registry.counter(metricPrefix + ".loads", "outcome", key));
  }

  private Timer loadTimer(String outcome) {
    return loadTimers.computeIfAbsent(
        outcome, key -> registry.timer(metricPrefix + ".load.latency", "outcome", key));
  }
}
