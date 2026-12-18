/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Ticker;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import com.wxcount.common.error.SystemErrorCode;
import com.wxcount.common.exception.SystemException;
import java.time.Clock;

public final class TypedCacheBuilder<K, V extends ExpiringCacheValue> {

  private Long maximumSize;
  private Clock clock;
  private Ticker ticker;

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
    return new CaffeineTypedCache<>(
        CaffeineTypedCache.buildCache(maximumSize, clock, ticker), clock, ticker);
  }
}
