/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.framework.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Ticker;
import com.wxcount.common.cache.ExpiringCacheValue;
import com.wxcount.common.cache.TypedCache;
import java.time.Clock;
import java.util.concurrent.CompletableFuture;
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
  private final CacheMetrics metrics;

  private final AtomicLong lastInvalidationNanos = new AtomicLong();

  private final AtomicBoolean hasInvalidation = new AtomicBoolean();

  CaffeineTypedCache(Cache<K, V> cache, Clock clock, Ticker ticker) {
    this(cache, clock, ticker, null);
  }

  CaffeineTypedCache(Cache<K, V> cache, Clock clock, Ticker ticker, CacheMetrics metrics) {
    this.cache = cache;
    this.clock = clock;
    this.ticker = ticker;
    this.metrics = metrics;
  }

  @Override
  public V get(K key, Function<? super K, ? extends V> loader) {
    V cached = validValue(key);
    if (cached != null) {
      recordRequest(true);
      return cached;
    }

    InFlight<V> flight = null;
    long started = 0;
    boolean loadHere;
    cacheLock.lock();
    try {
      cached = validValue(key);
      if (cached != null) {
        loadHere = false;
      } else {
        started = ticker.read();
        flight = inFlight.get(key);
        loadHere = flight == null;
        if (loadHere) {
          flight = new InFlight<>();
          inFlight.put(key, flight);
        }
      }
    } finally {
      cacheLock.unlock();
    }
    if (cached != null) {
      recordRequest(true);
      return cached;
    }
    if (loadHere) {
      try {
        recordRequest(false);
      } catch (RuntimeException | Error e) {
        cacheLock.lock();
        try {
          inFlight.remove(key, flight);
        } finally {
          cacheLock.unlock();
        }
        flight.result.completeExceptionally(e);
        throw e;
      }
      return load(key, loader, flight, started);
    }
    recordRequest(false);
    return await(flight);
  }

  private V load(K key, Function<? super K, ? extends V> loader, InFlight<V> flight, long started) {
    long sample = metrics == null ? 0 : metrics.startLoad();
    try {
      V value;
      try {
        value = loader.apply(key);
      } catch (RuntimeException | Error e) {
        flight.result.completeExceptionally(e);
        recordLoadAfterFailure(e, sample);
        throw e;
      }
      if (value == null || value.expiresAt().isBefore(clock.instant())) {
        flight.result.complete(null);
        recordLoad("not_found", sample);
        return null;
      }

      String outcome;
      try {
        V cacheValue = value;
        cacheLock.lock();
        try {
          boolean store = !hasInvalidation.get() || started > lastInvalidationNanos.get();
          outcome = store ? "stored" : "discarded";
          cache.get(key, ignored -> store ? cacheValue : null);
        } finally {
          cacheLock.unlock();
        }
      } catch (RuntimeException | Error e) {
        flight.result.completeExceptionally(e);
        recordLoadAfterFailure(e, sample);
        throw e;
      }
      flight.result.complete(value);
      recordLoad(outcome, sample);
      return value;
    } finally {
      inFlight.remove(key, flight);
    }
  }

  private void recordRequest(boolean hit) {
    if (metrics != null) {
      metrics.recordRequest(hit);
    }
  }

  private void recordLoad(String outcome, long sample) {
    if (metrics != null) {
      metrics.recordLoad(outcome, sample);
    }
  }

  private void recordLoadAfterFailure(Throwable failure, long sample) {
    if (metrics != null) {
      metrics.recordLoadAfterFailure(failure, sample);
    }
  }

  private V await(InFlight<V> flight) {
    try {
      return flight.result.join();
    } catch (RuntimeException e) {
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
    validateInvalidationReason(reason);
    long sample = metrics == null ? 0 : metrics.startInvalidation();
    long invalidatedAt = ticker.read();
    try {
      cacheLock.lock();
      try {
        recordInvalidation(invalidatedAt);
        cache.invalidate(key);
      } finally {
        cacheLock.unlock();
      }
    } catch (RuntimeException | Error e) {
      stopInvalidationTimerAfterFailure(e, sample);
      throw e;
    }
    stopInvalidationTimer(sample);
    recordInvalidationCount(reason);
  }

  @Override
  public int invalidateIf(BiPredicate<K, V> predicate, Enum<?> reason) {
    validateInvalidationReason(reason);
    long sample = metrics == null ? 0 : metrics.startInvalidation();
    long invalidatedAt = ticker.read();
    int removed;
    try {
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

      cacheLock.lock();
      try {
        int[] removedCount = {0};
        matching.forEach(
            (key, value) -> {
              if (cache.asMap().remove(key, value)) {
                removedCount[0]++;
              }
            });
        removed = removedCount[0];
      } finally {
        cacheLock.unlock();
      }
    } catch (RuntimeException | Error e) {
      stopInvalidationTimerAfterFailure(e, sample);
      throw e;
    }
    stopInvalidationTimer(sample);
    recordInvalidationCount(reason);
    return removed;
  }

  @Override
  public void invalidateAll() {
    long sample = metrics == null ? 0 : metrics.startInvalidation();
    long invalidatedAt = ticker.read();
    try {
      cacheLock.lock();
      try {
        recordInvalidation(invalidatedAt);
        cache.invalidateAll();
      } finally {
        cacheLock.unlock();
      }
    } catch (RuntimeException | Error e) {
      stopInvalidationTimerAfterFailure(e, sample);
      throw e;
    }
    stopInvalidationTimer(sample);
  }

  private void stopInvalidationTimer(long sample) {
    if (metrics != null) {
      metrics.recordInvalidationLatency(sample);
    }
  }

  private void stopInvalidationTimerAfterFailure(Throwable failure, long sample) {
    if (metrics != null) {
      metrics.recordInvalidationLatencyAfterFailure(failure, sample);
    }
  }

  private void validateInvalidationReason(Enum<?> reason) {
    if (metrics != null) {
      metrics.validateInvalidationReason(reason);
    }
  }

  private void recordInvalidationCount(Enum<?> reason) {
    if (metrics != null) {
      metrics.recordInvalidation(reason);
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
        return TypedCacheBuilder.remainingNanos(clock, value);
      }

      @Override
      public long expireAfterUpdate(K key, V value, long currentTime, long currentDuration) {
        return TypedCacheBuilder.remainingNanos(clock, value);
      }

      @Override
      public long expireAfterRead(K key, V value, long currentTime, long currentDuration) {
        return currentDuration;
      }
    };
  }
}
