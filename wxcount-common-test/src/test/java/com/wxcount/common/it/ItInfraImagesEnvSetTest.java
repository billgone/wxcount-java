/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.common.it;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ItInfraImagesEnvSetTest {

  @Test
  @DisplayName("env POSTGRES_IMAGE set -> returns the value verbatim")
  void postgres_envSet_returnsVerbatim() {
    assertEquals("test-postgres-image", ItInfraImages.postgres());
  }

  @Test
  @DisplayName("env ELASTICSEARCH_IMAGE set -> returns the value verbatim")
  void elasticsearch_envSet_returnsVerbatim() {
    assertEquals("test-elasticsearch-image", ItInfraImages.elasticsearch());
  }

  @Test
  @DisplayName("env REDIS_IMAGE set -> returns the value verbatim")
  void redis_envSet_returnsVerbatim() {
    assertEquals("test-redis-image", ItInfraImages.redis());
  }

  @Test
  @DisplayName("env MINIO_IMAGE set -> returns the value verbatim")
  void minio_envSet_returnsVerbatim() {
    assertEquals("test-minio-image", ItInfraImages.minio());
  }

  @Test
  @DisplayName("env MYSQL_IMAGE set -> returns the value verbatim")
  void mysql_envSet_returnsVerbatim() {
    assertEquals("test-mysql-image", ItInfraImages.mysql());
  }

  @Test
  @DisplayName("env MYSQL_9_IMAGE set -> returns the value verbatim")
  void mysql9_envSet_returnsVerbatim() {
    assertEquals("test-mysql9-image", ItInfraImages.mysql9());
  }

  @Test
  @DisplayName("env RABBITMQ_IMAGE set -> returns the value verbatim")
  void rabbitmq_envSet_returnsVerbatim() {
    assertEquals("test-rabbitmq-image", ItInfraImages.rabbitmq());
  }

  @Test
  @DisplayName("env HATCHET_IMAGE set -> returns the value verbatim")
  void hatchet_envSet_returnsVerbatim() {
    assertEquals("test-hatchet-image", ItInfraImages.hatchet());
  }
}
