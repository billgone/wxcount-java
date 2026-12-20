/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.BadRequestException;
import com.wxcount.common.exception.SystemException;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;

public final class TypedCacheBuilder<K, V extends ExpiringCacheValue> {

  private Long maximumSize;
  private Clock clock;
  private Ticker ticker;
  private boolean metricsEnabled;
  private String metricPrefix;
  private MeterRegistry meterRegistry;
  private Class<? extends Enum<?>> invalidationReasonType;

  private TypedCacheBuilder() {}

  public static <K, V extends ExpiringCacheValue> TypedCacheBuilder<K, V> create() {
    return new TypedCacheBuilder<>();
  }

  public TypedCacheBuilder<K, V> maximumSize(long maximumSize) {
    this.maximumSize = maximumSize;
    return this;
  }

  public TypedCacheBuilder<K, V> clock(Clock clock) {
    this.clock = clock;
    return this;
  }

  public TypedCacheBuilder<K, V> ticker(Ticker ticker) {
    this.ticker = ticker;
    return this;
  }

  public TypedCacheBuilder<K, V> metrics(
      String metricPrefix,
      MeterRegistry registry,
      Class<? extends Enum<?>> invalidationReasonType) {
    this.metricsEnabled = true;
    this.metricPrefix = metricPrefix;
    this.meterRegistry = registry;
    this.invalidationReasonType = invalidationReasonType;
    return this;
  }

  public TypedCache<K, V> build() {
    if (maximumSize == null || maximumSize <= 0) {
      throw new SystemException(SystemErrorCode.ILLEGAL_STATE, "maximumSize 必须设置且大于 0");
    }
    if (clock == null) {
      throw new SystemException(SystemErrorCode.ILLEGAL_STATE, "clock 必须设置");
    }
    if (ticker == null) {
      throw new SystemException(SystemErrorCode.ILLEGAL_STATE, "ticker 必须设置");
    }
    if (metricsEnabled) {

      if (metricPrefix == null) {
        throw new BadRequestException(SystemErrorCode.INVALID_ARGUMENT, "metricPrefix 不能为 null");
      }
      if (metricPrefix.isBlank()) {
        throw new BadRequestException(SystemErrorCode.INVALID_ARGUMENT, "metricPrefix 不能为空白");
      }
      if (meterRegistry == null) {
        throw new BadRequestException(SystemErrorCode.INVALID_ARGUMENT, "启用指标时 registry 不能为 null");
      }
    }
    Cache<K, V> cache = buildCache(maximumSize, clock, ticker);
    CacheMetrics metrics =
        CacheMetrics.create(cache, metricPrefix, meterRegistry, invalidationReasonType);
    return new CaffeineTypedCache<>(cache, clock, ticker, metrics);
  }

  static <K, V extends ExpiringCacheValue> Cache<K, V> buildCache(
      long maximumSize, Clock clock, Ticker ticker) {
    return Caffeine.newBuilder()
        .maximumSize(maximumSize)
        .ticker(ticker)
        .expireAfter(CaffeineTypedCache.expiry(clock))
        .build();
  }

  static long remainingNanos(Clock clock, ExpiringCacheValue value) {
    Duration remaining = Duration.between(clock.instant(), value.expiresAt());
    if (remaining.isZero() || remaining.isNegative()) {
      return 0;
    }

    if (remaining.compareTo(Duration.ofNanos(Long.MAX_VALUE - 1)) >= 0) {
      return Long.MAX_VALUE;
    }
    return remaining.toNanos() + 1;
  }
}
