/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Ticker;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Function;

public final class CaffeineTypedCache<K, V extends ExpiringCacheValue> implements TypedCache<K, V> {

  private final Cache<K, V> cache;
  private final Clock clock;
  private final Ticker ticker;

  private final AtomicLong lastInvalidationNanos = new AtomicLong();

  CaffeineTypedCache(Cache<K, V> cache, Clock clock, Ticker ticker) {
    this.cache = cache;
    this.clock = clock;
    this.ticker = ticker;
  }

  @Override
  public V get(K key, Function<? super K, ? extends V> loader) {
    V cached = cache.getIfPresent(key);
    if (cached != null) {
      if (cached.expiresAt().isBefore(clock.instant())) {
        cache.invalidate(key);
      } else {
        return cached;
      }
    }

    @SuppressWarnings("PMD.UnusedLocalVariable")
    long started = ticker.read();
    AtomicReference<V> holder = new AtomicReference<>();
    V stored =
        cache.get(
            key,
            k -> {
              V value = loader.apply(k);
              if (value == null || value.expiresAt().isBefore(clock.instant())) {
                return null;
              }
              holder.set(value);
              return value;
            });
    return stored != null ? stored : holder.get();
  }

  @Override
  public void invalidate(K key, Enum<?> reason) {
    lastInvalidationNanos.set(ticker.read());
    cache.invalidate(key);
  }

  @Override
  public int invalidateIf(BiPredicate<K, V> predicate, Enum<?> reason) {
    lastInvalidationNanos.set(ticker.read());
    AtomicInteger removed = new AtomicInteger();
    cache
        .asMap()
        .forEach(
            (k, v) -> {
              if (predicate.test(k, v)) {
                cache.invalidate(k);
                removed.incrementAndGet();
              }
            });
    return removed.get();
  }

  @Override
  public void invalidateAll() {
    lastInvalidationNanos.set(ticker.read());
    cache.invalidateAll();
  }

  @Override
  public boolean containsKey(K key) {
    V cached = cache.getIfPresent(key);
    if (cached == null) {
      return false;
    }
    if (cached.expiresAt().isBefore(clock.instant())) {
      cache.invalidate(key);
      return false;
    }
    return true;
  }

  @Override
  public long estimatedSize() {
    return cache.estimatedSize();
  }

  static <K, V extends ExpiringCacheValue> Expiry<K, V> expiry(Clock clock) {
    return new Expiry<>() {
      @Override
      public long expireAfterCreate(K key, V value, long currentTime) {
        return remainingNanos(clock, value);
      }

      @Override
      public long expireAfterUpdate(K key, V value, long currentTime, long currentDuration) {
        return remainingNanos(clock, value);
      }

      @Override
      public long expireAfterRead(K key, V value, long currentTime, long currentDuration) {
        return currentDuration;
      }
    };
  }

  private static long remainingNanos(Clock clock, ExpiringCacheValue value) {
    Duration remaining = Duration.between(clock.instant(), value.expiresAt());
    if (remaining.isZero() || remaining.isNegative()) {
      return 0;
    }

    if (remaining.compareTo(Duration.ofNanos(Long.MAX_VALUE - 1)) >= 0) {
      return Long.MAX_VALUE;
    }
    return remaining.toNanos() + 1;
  }

  static <K, V extends ExpiringCacheValue> Cache<K, V> buildCache(
      long maximumSize, Clock clock, Ticker ticker) {
    return Caffeine.newBuilder()
        .maximumSize(maximumSize)
        .ticker(ticker)
        .expireAfter(expiry(clock))
        .build();
  }
}
