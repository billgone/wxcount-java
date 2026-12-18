/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.common.cache;

import java.time.Instant;

public interface ExpiringCacheValue {

  Instant expiresAt();
}
