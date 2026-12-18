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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.Function;

public final class CaffeineTypedCache<K, V extends ExpiringCacheValue> implements TypedCache<K, V> {

  private final Cache<K, V> cache;
  private final Clock clock;
  private final Ticker ticker;
  private final ReentrantLock cacheLock = new ReentrantLock();
  private final ConcurrentMap<K, InFlight<V>> inFlight = new ConcurrentHashMap<>();

  private final AtomicLong lastInvalidationNanos = new AtomicLong();

  private final AtomicBoolean hasInvalidation = new AtomicBoolean();

  CaffeineTypedCache(Cache<K, V> cache, Clock clock, Ticker ticker) {
    this.cache = cache;
    this.clock = clock;
    this.ticker = ticker;
  }

  @Override
  public V get(K key, Function<? super K, ? extends V> loader) {
    V cached = validValue(key);
    if (cached != null) {
      return cached;
    }

    InFlight<V> flight;
    long started;
    boolean loadHere;
    cacheLock.lock();
    try {
      cached = validValue(key);
      if (cached != null) {
        return cached;
      }
      started = ticker.read();
      flight = inFlight.get(key);
      loadHere = flight == null;
      if (loadHere) {
        flight = new InFlight<>();
        inFlight.put(key, flight);
      }
    } finally {
      cacheLock.unlock();
    }
    return loadHere ? load(key, loader, flight, started) : await(flight);
  }

  private V load(K key, Function<? super K, ? extends V> loader, InFlight<V> flight, long started) {
    try {
      V value = loader.apply(key);
      V result = value == null || value.expiresAt().isBefore(clock.instant()) ? null : value;
      if (result != null) {
        V cacheValue = result;
        cacheLock.lock();
        try {
          if (!hasInvalidation.get() || started > lastInvalidationNanos.get()) {
            cache.get(key, ignored -> cacheValue);
          } else {
            cache.get(key, ignored -> null);
          }
        } finally {
          cacheLock.unlock();
        }
      }
      flight.result.complete(result);
      return result;
    } catch (RuntimeException | Error e) {
      flight.result.completeExceptionally(e);
      throw e;
    } finally {
      inFlight.remove(key, flight);
    }
  }

  private V await(InFlight<V> flight) {
    try {
      return flight.result.join();
    } catch (CompletionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof RuntimeException runtimeException) {
        throw runtimeException;
      }
      if (cause instanceof Error error) {
        throw error;
      }
      throw e;
    }
  }

  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  private V validValue(K key) {
    cacheLock.lock();
    try {
      V cached = cache.getIfPresent(key);
      if (cached != null && cached.expiresAt().isBefore(clock.instant())) {
        if (cache.getIfPresent(key) == cached) {
          cache.asMap().remove(key, cached);
        }
        return null;
      }
      return cached;
    } finally {
      cacheLock.unlock();
    }
  }

  @Override
  public void invalidate(K key, Enum<?> reason) {
    long invalidatedAt = ticker.read();
    cacheLock.lock();
    try {
      recordInvalidation(invalidatedAt);
      cache.invalidate(key);
    } finally {
      cacheLock.unlock();
    }
  }

  @Override
  public int invalidateIf(BiPredicate<K, V> predicate, Enum<?> reason) {
    long invalidatedAt = ticker.read();
    ConcurrentMap<K, V> snapshot;
    cacheLock.lock();
    try {
      recordInvalidation(invalidatedAt);
      snapshot = new ConcurrentHashMap<>(cache.asMap());
    } finally {
      cacheLock.unlock();
    }

    ConcurrentMap<K, V> matching = new ConcurrentHashMap<>();
    snapshot.forEach(
        (key, value) -> {
          if (predicate.test(key, value)) {
            matching.put(key, value);
          }
        });

    int[] removed = {0};
    cacheLock.lock();
    try {
      matching.forEach(
          (key, value) -> {
            if (cache.asMap().remove(key, value)) {
              removed[0]++;
            }
          });
      return removed[0];
    } finally {
      cacheLock.unlock();
    }
  }

  @Override
  public void invalidateAll() {
    long invalidatedAt = ticker.read();
    cacheLock.lock();
    try {
      recordInvalidation(invalidatedAt);
      cache.invalidateAll();
    } finally {
      cacheLock.unlock();
    }
  }

  private void recordInvalidation(long invalidatedAt) {
    lastInvalidationNanos.accumulateAndGet(invalidatedAt, Math::max);
    hasInvalidation.set(true);
    inFlight.clear();
  }

  @Override
  public boolean containsKey(K key) {
    return validValue(key) != null;
  }

  @Override
  public long estimatedSize() {
    return cache.estimatedSize();
  }

  private static final class InFlight<V> {
    private final CompletableFuture<V> result = new CompletableFuture<>();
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
