/*
 * Copyright (c) 2026 Yiting Qiang
 * SPDX-License-Identifier: MPL-2.0
 */
package com.wxcount.common.it;

import com.wxcount.common.exception.InternalErrorException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ItInfraImagesTest {

  private static void assertFailFast(Executable getter, String envVar) {
    InternalErrorException ex = assertThrows(InternalErrorException.class, getter);
    assertNotNull(ex.getMessage());
    assertTrue(ex.getMessage().contains(envVar), "actual=" + ex.getMessage());
  }

  @Test
  @DisplayName("env POSTGRES_IMAGE not set -> fail-fast throws InternalErrorException")
  void postgres_envMissing_failFast() {
    assertFailFast(ItInfraImages::postgres, "POSTGRES_IMAGE");
  }

  @Test
  @DisplayName("env ELASTICSEARCH_IMAGE not set -> fail-fast throws InternalErrorException")
  void elasticsearch_envMissing_failFast() {
    assertFailFast(ItInfraImages::elasticsearch, "ELASTICSEARCH_IMAGE");
  }

  @Test
  @DisplayName("env REDIS_IMAGE not set -> fail-fast throws InternalErrorException")
  void redis_envMissing_failFast() {
    assertFailFast(ItInfraImages::redis, "REDIS_IMAGE");
  }

  @Test
  @DisplayName("env MINIO_IMAGE not set -> fail-fast throws InternalErrorException")
  void minio_envMissing_failFast() {
    assertFailFast(ItInfraImages::minio, "MINIO_IMAGE");
  }

  @Test
  @DisplayName("env MYSQL_IMAGE not set -> fail-fast throws InternalErrorException")
  void mysql_envMissing_failFast() {
    assertFailFast(ItInfraImages::mysql, "MYSQL_IMAGE");
  }

  @Test
  @DisplayName("env MYSQL_9_IMAGE not set -> fail-fast throws InternalErrorException")
  void mysql9_envMissing_failFast() {
    assertFailFast(ItInfraImages::mysql9, "MYSQL_9_IMAGE");
  }

  @Test
  @DisplayName("env RABBITMQ_IMAGE not set -> fail-fast throws InternalErrorException")
  void rabbitmq_envMissing_failFast() {
    assertFailFast(ItInfraImages::rabbitmq, "RABBITMQ_IMAGE");
  }

  @Test
  @DisplayName("env HATCHET_IMAGE not set -> fail-fast throws InternalErrorException")
  void hatchet_envMissing_failFast() {
    assertFailFast(ItInfraImages::hatchet, "HATCHET_IMAGE");
  }
}
