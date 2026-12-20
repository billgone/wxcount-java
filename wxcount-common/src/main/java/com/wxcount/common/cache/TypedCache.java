/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.common.cache;

import com.wxcount.common.exception.SystemException;
import java.util.function.BiPredicate;
import java.util.function.Function;

public interface TypedCache<K, V extends ExpiringCacheValue> {

  V get(K key, Function<? super K, ? extends V> loader);

  void invalidate(K key, Enum<?> reason);

  int invalidateIf(BiPredicate<K, V> predicate, Enum<?> reason);

  void invalidateAll();

  boolean containsKey(K key);

  long estimatedSize();
}
