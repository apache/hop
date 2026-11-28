/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.transforms.synchronizeaftermerge;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Pins what Synchronize after merge does today with one row per INSERT, UPDATE and DELETE, on H2
 * and DuckDB, on the two paths a new way of writing rows must leave alone:
 *
 * <ul>
 *   <li>{@link Mode#RECOVERED}: a connection whose batch failure contract is validated, so the
 *       failed batches of the three statements are recovered;
 *   <li>{@link Mode#LEGACY}: {@code HOP_DATABASE_BATCH_RECOVERY=LEGACY}, the batch handling the
 *       transform always had.
 * </ul>
 *
 * <p>Each run is reduced to the line of {@link SynchronizeAfterMergeScenario}. The lines are what
 * the runs give today, including behaviour that may not be what one wants: they are here to show
 * that it does not change.
 */
class SynchronizeAfterMergeOneRowPathTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  enum Db {
    H2,
    DUCKDB
  }

  enum Mode {
    RECOVERED,
    LEGACY
  }

  /** A new database of the given kind. */
  static DatabaseMeta database(Db db, String name) {
    String unique = name.toLowerCase() + UUID.randomUUID().toString().replace("-", "");
    if (db == Db.H2) {
      return new DatabaseMeta(
          "h2", "H2", "Native", "", "mem:" + unique + ";DB_CLOSE_DELAY=-1", "", "sa", "");
    }
    return new DatabaseMeta(
        "duckdb",
        "DuckDB",
        "Native",
        "",
        folder.resolve(unique + ".duckdb").toString(),
        "",
        "",
        "");
  }

  /** What every run gives today, by database, mode and scenario. */
  static final Map<String, String> EXPECTED =
      Map.ofEntries(
          Map.entry(
              "DUCKDB LEGACY CLEAN",
              "target=[1:r1, 2:r2, 4:r4, 5:r5, 7:r7, 8:r8, 10:r10, 11:r11, 13:r13, 14:r14, 16:r16, 17:r17, 19:r19, 20:r20, 22:r22, 23:r23] out=[u1, i2, d3, u4, i5, d6, u7, i8, d9, u10, i11, d12, u13, i14, d15, u16, i17, d18, u19, i20, d21, u22, i23] err=[] codes=[] kinds=[] outAtRead=0x1,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1,10x1,11x1,12x1,13x1,14x1,15x1,16x1,17x1,18x1,19x1,20x1,21x1,22x1,23x1 errAtRead=0x24 counters=[0, 8, 15, 0, 23, 0] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB LEGACY ERROR_HOP",
              "target=[1:x, 2:x, 3:x, 4:x, 6:x, 7:x, 8:x, 9:x, 10:x, 12:x, 13:x, 15:x, 16:x, 17:x, 18:x, 19:x, 21:x, 22:x] out=[u1] err=[i2, d3, u4, i5, d6, u7, i8, d9, u10, i11, d12, u13, i14, d15, u16, i17, d18, u19, i20, d21, u22, i23] codes=[SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001] kinds=[row, row, row, other, other, other, other, other, other, other, other, other, other, other, other, other, other, other, other, other, other, other] outAtRead=0x1,1x23 errAtRead=0x2,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1,10x1,11x1,12x1,13x1,14x1,15x1,16x1,17x1,18x1,19x1,20x1,21x1,22x1 counters=[0, 0, 1, 0, 1, 22] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB LEGACY FAILURE_WITHOUT_ERROR_HOP",
              "target=[1:r1, 2:r2, 3:x, 4:r4, 5:r5, 6:x, 7:r7, 8:r8, 9:x, 10:r10, 11:r11, 12:x, 13:x, 14:r14, 15:x, 16:x, 17:r17, 18:x, 19:x, 20:r20, 21:x, 22:x, 24:x, 25:x] out=[] err=[] codes=[] kinds=[] outAtRead=0x26 errAtRead=0x26 counters=[0, 0, 17, 0, 0, 0] errors=1 stopped=true"),
          Map.entry(
              "DUCKDB LEGACY LOOKUP",
              "target=[1:x, 2:x, 3:x, 4:x, 6:x] out=[u1, i5] err=[u11, d12, u2, d3, s6, u4] codes=[SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001] kinds=[not-found, not-found, row, other, other, other] outAtRead=0x1,1x2,2x6 errAtRead=0x2,1x2,2x1,3x1,4x1,5x1,6x1 counters=[4, 1, 1, 0, 2, 6] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB LEGACY NO_BATCH",
              "target=[1:x, 3:x, 4:x, 5:x, 6:x, 7:x, 9:x, 10:x, 12:x] out=[u1, i2, d3] err=[u4, i5, d6, u7, i8, d9, u10, i11, d12] codes=[SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001] kinds=[row, row, row, other, other, other, other, other, other] outAtRead=0x1,1x1,2x1,3x10 errAtRead=0x4,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1 counters=[0, 1, 2, 0, 3, 9] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB LEGACY REPEATED_KEYS",
              "target=[1:x, 2:x, 3:x, 4:x] out=[u1, u1, d2, i2, u2, i30, d30, i30, s5] err=[u3, u3, d4, d4, u1, u30] codes=[SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001] kinds=[row, other, row, other, other, other] outAtRead=0x1,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x5,9x3 errAtRead=0x9,1x1,2x1,3x1,4x2,5x1,6x1 counters=[0, 3, 5, 1, 9, 6] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB LEGACY TABLES_IN_FIELD",
              "sam_a=[1:x, 2:x] sam_b=[1:x, 2:x] out=[u1@sam_a] err=[i1@sam_b, i3@sam_a, u2@sam_b, d2@sam_a, u1@sam_b, i4@sam_a, d1@sam_b] codes=[SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001] kinds=[row, row, row, row, other, other, row] outAtRead=0x1,1x8 errAtRead=0x2,1x1,2x1,3x1,4x1,5x1,6x1,7x1 counters=[0, 0, 1, 0, 1, 7] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB LEGACY UNBOUND",
              "target=[1:r1, 2:r2, 4:r4, 7:x, 8:r8, 9:x, 10:r10, 11:r11] out=[u1, i2, d3, u4, d6, i8, u10, i11, d12] err=[ix5, ux7, dx9] codes=[SUYNC001, SUYNC001, SUYNC001] kinds=[other, other, other] outAtRead=0x1,1x1,2x1,3x1,4x2,5x2,6x2,7x1,8x1,9x1 errAtRead=0x5,1x2,2x2,3x4 counters=[0, 3, 6, 0, 9, 3] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB LEGACY UNBOUND_WITHOUT_ERROR_HOP",
              "target=[1:r1, 3:x, 4:r4, 6:x, 7:r7, 9:x, 10:r10, 12:x, 13:x, 15:x, 16:x, 18:x, 19:x, 21:x, 22:x, 24:x, 25:x] out=[] err=[] codes=[] kinds=[] outAtRead=0x13 errAtRead=0x13 counters=[0, 0, 8, 0, 0, 0] errors=1 stopped=true"),
          Map.entry(
              "DUCKDB RECOVERED CLEAN",
              "target=[1:r1, 2:r2, 4:r4, 5:r5, 7:r7, 8:r8, 10:r10, 11:r11, 13:r13, 14:r14, 16:r16, 17:r17, 19:r19, 20:r20, 22:r22, 23:r23] out=[u1, i2, d3, u4, i5, d6, u7, i8, d9, u10, i11, d12, u13, i14, d15, u16, i17, d18, u19, i20, d21, u22, i23] err=[] codes=[] kinds=[] outAtRead=0x10,1x10,2x4 errAtRead=0x24 counters=[0, 8, 15, 0, 23, 0] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB RECOVERED ERROR_HOP",
              "target=[1:r1, 2:x, 3:x, 4:x, 5:r5, 7:r7, 8:x, 9:x, 10:r10, 11:r11, 13:x, 14:r14, 16:r16, 17:x, 19:r19, 20:r20, 21:x, 22:r22, 23:r23] out=[u1, i5, d6, u7, u10, i11, d12, i14, d15, u16, d18, u19, i20, u22, i23] err=[i2, d3, u4, i8, d9, u13, i17, d21] codes=[SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002] kinds=[driver, driver, driver, driver, driver, driver, driver, driver] outAtRead=0x10,1x14 errAtRead=0x20,1x4 counters=[0, 5, 10, 0, 15, 8] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB RECOVERED FAILURE_WITHOUT_ERROR_HOP",
              "target=[1:r1, 2:r2, 3:x, 4:r4, 5:r5, 6:x, 7:r7, 8:r8, 9:x, 10:r10, 11:r11, 12:x, 13:x, 14:r14, 15:x, 16:x, 17:r17, 18:x, 19:x, 20:r20, 21:x, 22:x, 24:x, 25:x] out=[u1, i2, u4, i5, u7, i8, u10, i11, i14, i17, i20] err=[] codes=[] kinds=[] outAtRead=0x10,1x10,2x6 errAtRead=0x26 counters=[0, 7, 4, 0, 11, 0] errors=1 stopped=true"),
          Map.entry(
              "DUCKDB RECOVERED LOOKUP",
              "target=[1:r1, 2:x, 4:r4, 5:r5, 6:x] out=[u1, i5, d3, s6, u4] err=[u11, d12, u2] codes=[SUYNC001, SUYNC001, SUYNC002] kinds=[not-found, not-found, driver] outAtRead=0x5,1x2,4x2 errAtRead=0x5,1x2,3x2 counters=[7, 1, 3, 1, 5, 3] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB RECOVERED NO_BATCH",
              "target=[1:x, 3:x, 4:x, 5:x, 6:x, 7:x, 9:x, 10:x, 12:x] out=[u1, i2, d3] err=[u4, i5, d6, u7, i8, d9, u10, i11, d12] codes=[SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001] kinds=[row, row, row, other, other, other, other, other, other] outAtRead=0x1,1x1,2x1,3x10 errAtRead=0x4,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1 counters=[0, 1, 2, 0, 3, 9] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB RECOVERED REPEATED_KEYS",
              "target=[1:g, 2:d, 3:f, 30:h] out=[u1, u1, d2, i2, u2, i30, d30, i30, u3, d4, d4, s5, u1, u30] err=[u3] codes=[SUYNC002] kinds=[driver] outAtRead=0x4,3x1,4x2,6x1,7x7,13x1 errAtRead=0x15,1x1 counters=[0, 3, 10, 1, 14, 1] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB RECOVERED TABLES_IN_FIELD",
              "sam_a=[1:r1, 3:r3, 4:r4] sam_b=[2:x] out=[u1@sam_a, i3@sam_a, d2@sam_a, u1@sam_b, i4@sam_a, d1@sam_b] err=[i1@sam_b, u2@sam_b] codes=[SUYNC002, SUYNC002] kinds=[driver, driver] outAtRead=0x6,4x3 errAtRead=0x6,2x3 counters=[0, 2, 4, 0, 6, 2] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB RECOVERED UNBOUND",
              "target=[1:r1, 2:r2, 4:r4, 7:x, 8:r8, 9:x, 10:r10, 11:r11] out=[u1, i2, d3, u4, d6, i8, u10, i11, d12] err=[ix5, ux7, dx9] codes=[SUYNC001, SUYNC001, SUYNC001] kinds=[other, other, other] outAtRead=0x4,1x5,6x4 errAtRead=0x9,3x4 counters=[0, 3, 6, 0, 9, 3] errors=0 stopped=false"),
          Map.entry(
              "DUCKDB RECOVERED UNBOUND_WITHOUT_ERROR_HOP",
              "target=[1:r1, 3:x, 4:r4, 6:x, 7:r7, 9:x, 10:r10, 12:x, 13:x, 15:x, 16:x, 18:x, 19:x, 21:x, 22:x, 24:x, 25:x] out=[u1, u4, u7, u10] err=[] codes=[] kinds=[] outAtRead=0x10,1x3 errAtRead=0x13 counters=[0, 0, 4, 0, 4, 0] errors=1 stopped=true"),
          Map.entry(
              "H2 LEGACY CLEAN",
              "target=[1:r1, 2:r2, 4:r4, 5:r5, 7:r7, 8:r8, 10:r10, 11:r11, 13:r13, 14:r14, 16:r16, 17:r17, 19:r19, 20:r20, 22:r22, 23:r23] out=[u1, i2, d3, u4, i5, d6, u7, i8, d9, u10, i11, d12, u13, i14, d15, u16, i17, d18, u19, i20, d21, u22, i23] err=[] codes=[] kinds=[] outAtRead=0x1,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1,10x1,11x1,12x1,13x1,14x1,15x1,16x1,17x1,18x1,19x1,20x1,21x1,22x1,23x1 errAtRead=0x24 counters=[0, 8, 15, 0, 23, 0] errors=0 stopped=false"),
          Map.entry(
              "H2 LEGACY ERROR_HOP",
              "target=[1:r1, 2:x, 3:x, 4:x, 5:r5, 7:r7, 8:x, 9:x, 10:r10, 11:r11, 13:x, 14:r14, 16:r16, 17:x, 19:r19, 20:r20, 21:x, 22:r22, 23:r23] out=[u1, i5, d6, u7, u10, i11, d12, i14, d15, u16, d18, u19, i20, u22, i23] err=[i2, d3, u4, i8, d9, u13, i17, d21] codes=[SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001, SUYNC001] kinds=[row, row, row, row, row, row, row, row] outAtRead=0x1,1x4,2x1,3x1,4x3,5x1,6x1,7x2,8x1,9x1,10x2,11x1,12x1,13x2,14x1,15x1 errAtRead=0x2,1x1,2x1,3x4,4x1,5x4,6x4,7x4,8x3 counters=[0, 5, 10, 0, 15, 8] errors=0 stopped=false"),
          Map.entry(
              "H2 LEGACY FAILURE_WITHOUT_ERROR_HOP",
              "target=[1:r1, 2:r2, 3:x, 4:r4, 5:r5, 6:x, 7:r7, 8:r8, 9:x, 10:r10, 11:r11, 12:x, 13:x, 14:r14, 15:x, 16:x, 17:r17, 18:x, 19:x, 20:r20, 21:x, 22:x, 24:x, 25:x] out=[] err=[] codes=[] kinds=[] outAtRead=0x26 errAtRead=0x26 counters=[0, 0, 17, 0, 0, 0] errors=1 stopped=true"),
          Map.entry(
              "H2 LEGACY LOOKUP",
              "target=[1:r1, 2:x, 4:r4, 5:r5, 6:x] out=[u1, i5, d3, s6, u4] err=[u11, d12, u2] codes=[SUYNC001, SUYNC001, SUYNC001] kinds=[not-found, not-found, row] outAtRead=0x1,1x2,2x3,3x1,4x1,5x1 errAtRead=0x2,1x2,2x1,3x4 counters=[7, 1, 3, 1, 5, 3] errors=0 stopped=false"),
          Map.entry(
              "H2 LEGACY NO_BATCH",
              "target=[1:r1, 2:r2, 4:x, 5:x, 6:x, 7:r7, 8:r8, 10:r10, 11:r11] out=[u1, i2, d3, u7, i8, d9, u10, i11, d12] err=[u4, i5, d6] codes=[SUYNC001, SUYNC001, SUYNC001] kinds=[row, row, row] outAtRead=0x1,1x1,2x1,3x4,4x1,5x1,6x1,7x1,8x1,9x1 errAtRead=0x4,1x1,2x1,3x7 counters=[0, 3, 6, 0, 9, 3] errors=0 stopped=false"),
          Map.entry(
              "H2 LEGACY REPEATED_KEYS",
              "target=[1:g, 2:d, 3:f, 30:h] out=[u1, u1, d2, i2, u2, i30, d30, i30, u3, d4, d4, s5, u1, u30] err=[u3] codes=[SUYNC001] kinds=[row] outAtRead=0x1,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x2,9x1,10x1,11x1,12x1,13x1,14x1 errAtRead=0x9,1x7 counters=[0, 3, 10, 1, 14, 1] errors=0 stopped=false"),
          Map.entry(
              "H2 LEGACY TABLES_IN_FIELD",
              "sam_a=[1:r1, 3:r3, 4:r4] sam_b=[2:x] out=[u1@sam_a, i3@sam_a, d2@sam_a, u1@sam_b, i4@sam_a, d1@sam_b] err=[i1@sam_b, u2@sam_b] codes=[SUYNC001, SUYNC001] kinds=[row, row] outAtRead=0x1,1x2,2x2,3x1,4x1,5x1,6x1 errAtRead=0x2,1x2,2x5 counters=[0, 2, 4, 0, 6, 2] errors=0 stopped=false"),
          Map.entry(
              "H2 LEGACY UNBOUND",
              "target=[1:r1, 2:r2, 4:r4, 7:x, 8:r8, 9:x, 10:r10, 11:r11] out=[u1, i2, d3, u4, d6, i8, u10, i11, d12] err=[ix5, ux7, dx9] codes=[SUYNC001, SUYNC001, SUYNC001] kinds=[other, other, other] outAtRead=0x1,1x1,2x1,3x1,4x2,5x2,6x2,7x1,8x1,9x1 errAtRead=0x5,1x2,2x2,3x4 counters=[0, 3, 6, 0, 9, 3] errors=0 stopped=false"),
          Map.entry(
              "H2 LEGACY UNBOUND_WITHOUT_ERROR_HOP",
              "target=[1:r1, 3:x, 4:r4, 6:x, 7:r7, 9:x, 10:r10, 12:x, 13:x, 15:x, 16:x, 18:x, 19:x, 21:x, 22:x, 24:x, 25:x] out=[] err=[] codes=[] kinds=[] outAtRead=0x13 errAtRead=0x13 counters=[0, 0, 8, 0, 0, 0] errors=1 stopped=true"),
          Map.entry(
              "H2 RECOVERED CLEAN",
              "target=[1:r1, 2:r2, 4:r4, 5:r5, 7:r7, 8:r8, 10:r10, 11:r11, 13:r13, 14:r14, 16:r16, 17:r17, 19:r19, 20:r20, 22:r22, 23:r23] out=[u1, i2, d3, u4, i5, d6, u7, i8, d9, u10, i11, d12, u13, i14, d15, u16, i17, d18, u19, i20, d21, u22, i23] err=[] codes=[] kinds=[] outAtRead=0x10,1x10,2x4 errAtRead=0x24 counters=[0, 8, 15, 0, 23, 0] errors=0 stopped=false"),
          Map.entry(
              "H2 RECOVERED ERROR_HOP",
              "target=[1:r1, 2:x, 3:x, 4:x, 5:r5, 7:r7, 8:x, 9:x, 10:r10, 11:r11, 13:x, 14:r14, 16:r16, 17:x, 19:r19, 20:r20, 21:x, 22:r22, 23:r23] out=[u1, i5, d6, u7, u10, i11, d12, i14, d15, u16, d18, u19, i20, u22, i23] err=[i2, d3, u4, i8, d9, u13, i17, d21] codes=[SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002, SUYNC002] kinds=[driver, driver, driver, driver, driver, driver, driver, driver] outAtRead=0x10,1x14 errAtRead=0x20,1x4 counters=[0, 5, 10, 0, 15, 8] errors=0 stopped=false"),
          Map.entry(
              "H2 RECOVERED FAILURE_WITHOUT_ERROR_HOP",
              "target=[1:r1, 2:r2, 3:x, 4:r4, 5:r5, 6:x, 7:r7, 8:r8, 9:x, 10:r10, 11:r11, 12:x, 13:x, 14:r14, 15:x, 16:x, 17:r17, 18:x, 19:x, 20:r20, 21:x, 22:x, 24:x, 25:x] out=[u1, i2, u4, i5, u7, i8, u10, i11, i14, i17, i20] err=[] codes=[] kinds=[] outAtRead=0x10,1x10,2x6 errAtRead=0x26 counters=[0, 7, 4, 0, 11, 0] errors=1 stopped=true"),
          Map.entry(
              "H2 RECOVERED LOOKUP",
              "target=[1:r1, 2:x, 4:r4, 5:r5, 6:x] out=[u1, i5, d3, s6, u4] err=[u11, d12, u2] codes=[SUYNC001, SUYNC001, SUYNC002] kinds=[not-found, not-found, driver] outAtRead=0x5,1x2,4x2 errAtRead=0x5,1x2,3x2 counters=[7, 1, 3, 1, 5, 3] errors=0 stopped=false"),
          Map.entry(
              "H2 RECOVERED NO_BATCH",
              "target=[1:r1, 2:r2, 4:x, 5:x, 6:x, 7:r7, 8:r8, 10:r10, 11:r11] out=[u1, i2, d3, u7, i8, d9, u10, i11, d12] err=[u4, i5, d6] codes=[SUYNC001, SUYNC001, SUYNC001] kinds=[row, row, row] outAtRead=0x1,1x1,2x1,3x4,4x1,5x1,6x1,7x1,8x1,9x1 errAtRead=0x4,1x1,2x1,3x7 counters=[0, 3, 6, 0, 9, 3] errors=0 stopped=false"),
          Map.entry(
              "H2 RECOVERED REPEATED_KEYS",
              "target=[1:g, 2:d, 3:f, 30:h] out=[u1, u1, d2, i2, u2, i30, d30, i30, u3, d4, d4, s5, u1, u30] err=[u3] codes=[SUYNC002] kinds=[driver] outAtRead=0x4,3x1,4x2,6x1,7x7,13x1 errAtRead=0x15,1x1 counters=[0, 3, 10, 1, 14, 1] errors=0 stopped=false"),
          Map.entry(
              "H2 RECOVERED TABLES_IN_FIELD",
              "sam_a=[1:r1, 3:r3, 4:r4] sam_b=[2:x] out=[u1@sam_a, i3@sam_a, d2@sam_a, u1@sam_b, i4@sam_a, d1@sam_b] err=[i1@sam_b, u2@sam_b] codes=[SUYNC002, SUYNC002] kinds=[driver, driver] outAtRead=0x6,4x3 errAtRead=0x6,2x3 counters=[0, 2, 4, 0, 6, 2] errors=0 stopped=false"),
          Map.entry(
              "H2 RECOVERED UNBOUND",
              "target=[1:r1, 2:r2, 4:r4, 7:x, 8:r8, 9:x, 10:r10, 11:r11] out=[u1, i2, d3, u4, d6, i8, u10, i11, d12] err=[ix5, ux7, dx9] codes=[SUYNC001, SUYNC001, SUYNC001] kinds=[other, other, other] outAtRead=0x4,1x5,6x4 errAtRead=0x9,3x4 counters=[0, 3, 6, 0, 9, 3] errors=0 stopped=false"),
          Map.entry(
              "H2 RECOVERED UNBOUND_WITHOUT_ERROR_HOP",
              "target=[1:r1, 3:x, 4:r4, 6:x, 7:r7, 9:x, 10:r10, 12:x, 13:x, 15:x, 16:x, 18:x, 19:x, 21:x, 22:x, 24:x, 25:x] out=[u1, u4, u7, u10] err=[] codes=[] kinds=[] outAtRead=0x10,1x3 errAtRead=0x13 counters=[0, 0, 4, 0, 4, 0] errors=1 stopped=true"));

  static Stream<Arguments> runs() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Mode mode : Mode.values()) {
        for (SynchronizeAfterMergeScenario scenario : SynchronizeAfterMergeScenario.values()) {
          arguments.add(Arguments.of(db, mode, scenario));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("runs")
  void oneRowPerStatementRunsAsToday(Db db, Mode mode, SynchronizeAfterMergeScenario scenario)
      throws Exception {
    String line =
        scenario.run(
            name -> database(db, name), run -> run.recovery(mode == Mode.LEGACY ? "LEGACY" : null));

    assertEquals(
        EXPECTED.get(db + " " + mode + " " + scenario), line, db + " " + mode + " " + scenario);
  }
}
