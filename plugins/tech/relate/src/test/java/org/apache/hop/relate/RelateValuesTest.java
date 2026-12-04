/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.relate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import ai.relatedb.DurationValue;
import ai.relatedb.Node;
import ai.relatedb.Path;
import ai.relatedb.Point;
import ai.relatedb.Relationship;
import ai.relatedb.VectorValue;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.graph.GraphNodeValue;
import org.apache.hop.core.graph.GraphPathValue;
import org.apache.hop.core.graph.GraphRelationshipValue;
import org.junit.jupiter.api.Test;

/** The conversion of parameters to the types Relate binds, and of results to graph values. */
class RelateValuesTest {

  @Test
  void typesRelateBindsAreKept() {
    LocalDate date = LocalDate.of(2026, 12, 3);
    ZonedDateTime zoned = ZonedDateTime.of(2026, 12, 3, 10, 0, 0, 0, ZoneId.of("Europe/Brussels"));
    VectorValue vector = new VectorValue("FLOAT32", List.of(1.0, 2.0));
    for (Object value :
        new Object[] {"text", true, 42L, 7, (short) 3, (byte) 1, 1.5, 2.5f, date, zoned, vector}) {
      assertSame(value, RelateValues.toParameter(value), "for " + value.getClass());
    }
    assertNull(RelateValues.toParameter(null));
  }

  @Test
  void numbersRelateDoesNotBindAreConverted() {
    assertEquals(12L, RelateValues.toParameter(BigInteger.valueOf(12)));
    String huge = "123456789012345678901234567890";
    assertEquals(huge, RelateValues.toParameter(new BigInteger(huge)));
    assertEquals(1.25, RelateValues.toParameter(new BigDecimal("1.25")));
  }

  /** Binary values are Base64 text, as on FalkorDB and Apache AGE. */
  @Test
  void binaryValuesAreBase64() {
    assertEquals("AQID", RelateValues.toParameter(new byte[] {1, 2, 3}));
  }

  @Test
  void datesAreJavaTimeValues() {
    Timestamp timestamp = Timestamp.valueOf("2026-12-03 10:15:30.123456789");
    assertEquals(
        LocalDateTime.of(2026, 12, 3, 10, 15, 30, 123456789), RelateValues.toParameter(timestamp));
    assertEquals(
        LocalDate.of(2026, 12, 3), RelateValues.toParameter(java.sql.Date.valueOf("2026-12-03")));

    Date date = new Date(1_764_756_000_000L);
    assertEquals(date.toInstant(), RelateValuesTest.toInstant(RelateValues.toParameter(date)));

    Instant instant = Instant.parse("2026-12-03T09:00:00Z");
    assertEquals(
        OffsetDateTime.of(2026, 12, 3, 9, 0, 0, 0, ZoneOffset.UTC),
        RelateValues.toParameter(instant));
  }

  /**
   * Relate takes region ids and offsets, not ids without a region like UTC, GMT or CET: those are
   * passed with their offset.
   */
  @Test
  void zonesWithoutARegionArePassedAsOffsets() {
    LocalDateTime time = LocalDateTime.of(2026, 7, 1, 12, 0);
    for (String zone : new String[] {"UTC", "GMT", "CET", "EST5EDT"}) {
      ZonedDateTime zoned = time.atZone(ZoneId.of(zone));
      assertEquals(zoned.toOffsetDateTime(), RelateValues.toParameter(zoned), zone);
    }
    for (String zone : new String[] {"Europe/Brussels", "Etc/UTC", "America/New_York"}) {
      ZonedDateTime zoned = time.atZone(ZoneId.of(zone));
      assertSame(zoned, RelateValues.toParameter(zoned), zone);
    }
    ZonedDateTime offset = time.atZone(ZoneOffset.ofHours(2));
    assertSame(offset, RelateValues.toParameter(offset));
  }

  static Instant toInstant(Object value) {
    if (value instanceof ZonedDateTime zoned) {
      return zoned.toInstant();
    }
    return ((OffsetDateTime) value).toInstant();
  }

  /** A vector field of a Hop row is a float array: Relate binds a list. */
  @Test
  void arraysAndCollectionsAreLists() {
    assertEquals(List.of(0.5f, 0.25f), RelateValues.toParameter(new float[] {0.5f, 0.25f}));
    assertEquals(List.of(1L, 2L), RelateValues.toParameter(new long[] {1L, 2L}));
    assertEquals(
        List.of("AQ==", 3.0),
        RelateValues.toParameter(Arrays.asList(new byte[] {1}, new BigDecimal("3"))));
    assertEquals(List.of("a"), RelateValues.toParameter(Set.of("a")));
    assertEquals(List.of("x"), RelateValues.toParameter(new String[] {"x"}));
  }

  @Test
  void mapsHaveStringKeysAndConvertedValues() {
    Map<Object, Object> map = new LinkedHashMap<>();
    map.put(1, new BigDecimal("2.5"));
    map.put("nested", Map.of("bytes", new byte[] {1}));
    assertEquals(
        Map.of("1", 2.5, "nested", Map.of("bytes", "AQ==")), RelateValues.toParameter(map));
  }

  private enum Ordinal {
    FIRST,
    SECOND
  }

  @Test
  void otherValuesAreText() {
    assertEquals("x", RelateValues.toParameter('x'));
    assertEquals("SECOND", RelateValues.toParameter(Ordinal.SECOND));
    assertEquals("http://hop", RelateValues.toParameter(java.net.URI.create("http://hop")));
  }

  @Test
  void parametersOfAStatement() {
    assertNull(RelateValues.toParameters(null));
    assertNull(RelateValues.toParameters(Map.of()));
    assertEquals(
        Map.of("a", 1.5, "b", "AQ=="),
        RelateValues.toParameters(Map.of("a", new BigDecimal("1.5"), "b", new byte[] {1})));
  }

  @Test
  void nodesRelationshipsAndPathsAreGraphValues() {
    Node alice = new Node("4:rl-id:n0", 0, List.of("Person"), Map.of("name", "Alice"));
    Node bob = new Node("4:rl-id:n1", 1, List.of("Person", "Admin"), Map.of("name", "Bob"));
    Relationship knows =
        new Relationship(
            "5:rl-id:r0", 0, "4:rl-id:n0", 0, "4:rl-id:n1", 1, "KNOWS", Map.of("since", 2020L));

    GraphNodeValue node = (GraphNodeValue) RelateValues.toValue(alice);
    assertEquals(
        new GraphNodeValue("4:rl-id:n0", List.of("Person"), Map.of("name", "Alice")), node);

    GraphRelationshipValue relationship = (GraphRelationshipValue) RelateValues.toValue(knows);
    assertEquals(
        new GraphRelationshipValue(
            "5:rl-id:r0", "KNOWS", "4:rl-id:n0", "4:rl-id:n1", Map.of("since", 2020L)),
        relationship);

    GraphPathValue path =
        (GraphPathValue) RelateValues.toValue(new Path(List.of(alice, knows, bob)));
    assertEquals(2, path.nodes().size());
    assertEquals(List.of("Person", "Admin"), path.nodes().get(1).labels());
    assertEquals(List.of(relationship), path.relationships());
  }

  @Test
  void vectorsDurationsAndPoints() {
    assertEquals(
        List.of(0.5, 0.25), RelateValues.toValue(new VectorValue("FLOAT32", List.of(0.5, 0.25))));
    assertEquals("P1M2DT3.5S", RelateValues.toValue(new DurationValue(1, 2, 3, 500_000_000)));
    assertEquals("P0M1DT7200S", RelateValues.toValue(new DurationValue(0, 1, 7200, 0)));
    assertEquals(
        "point({srid: 7203, x: 1.0, y: 2.0})", RelateValues.toValue(new Point(7203, 1, 2, null)));
    assertEquals(
        "point({srid: 4979, x: 4.5, y: 50.8, z: 12.0})",
        RelateValues.toValue(new Point(4979, 4.5, 50.8, 12.0)));
  }

  @Test
  void nestedValuesAreConverted() {
    Node node = new Node("4:rl-id:n0", 0, List.of("Doc"), Map.of("tags", List.of("a")));
    Object value =
        RelateValues.toValue(
            Map.of("nodes", List.of(node), "vector", new VectorValue("FLOAT64", List.of(1.0))));
    Map<?, ?> map = assertInstanceOf(Map.class, value);
    assertInstanceOf(GraphNodeValue.class, ((List<?>) map.get("nodes")).get(0));
    assertEquals(List.of(1.0), map.get("vector"));
  }

  @Test
  void rowsPairColumnsWithValues() {
    Map<String, Object> row =
        RelateValues.toRow(List.of("a", "b", "c"), Arrays.asList(1L, null, "x"));
    assertEquals(List.of("a", "b", "c"), List.copyOf(row.keySet()));
    assertEquals(1L, row.get("a"));
    assertNull(row.get("b"));
    assertEquals("x", row.get("c"));
    // A row shorter than the columns leaves the rest empty
    assertNull(RelateValues.toRow(List.of("a", "b"), List.of(1L)).get("b"));
  }
}
