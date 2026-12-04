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

import ai.relatedb.DurationValue;
import ai.relatedb.Node;
import ai.relatedb.Path;
import ai.relatedb.Point;
import ai.relatedb.Relationship;
import ai.relatedb.VectorValue;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.graph.GraphNodeValue;
import org.apache.hop.core.graph.GraphPathValue;
import org.apache.hop.core.graph.GraphRelationshipValue;

/**
 * Converts values between Hop and Relate. Relate binds a fixed set of Java types as statement
 * parameters and throws on any other: the parameters are converted to those first. Nodes,
 * relationships and paths in results become the graph values every graph connection returns.
 */
public final class RelateValues {

  private RelateValues() {}

  /** The parameters of a statement, converted to the types Relate binds. Null for none. */
  public static Map<String, Object> toParameters(Map<String, Object> parameters) {
    if (parameters == null || parameters.isEmpty()) {
      return null;
    }
    Map<String, Object> converted = new LinkedHashMap<>();
    parameters.forEach((name, value) -> converted.put(name, toParameter(value)));
    return converted;
  }

  /**
   * A parameter value as a type Relate binds. Binary values become Base64 strings, like on FalkorDB
   * and Apache AGE: Relate has no parameter type for them. Big decimals become doubles: Cypher has
   * no decimal type. Dates without a time zone are read in the time zone of the JVM.
   */
  public static Object toParameter(Object value) {
    if (value == null
        || value instanceof String
        || value instanceof Boolean
        || value instanceof Long
        || value instanceof Integer
        || value instanceof Short
        || value instanceof Byte
        || value instanceof Double
        || value instanceof Float
        || value instanceof LocalDate
        || value instanceof LocalTime
        || value instanceof OffsetTime
        || value instanceof LocalDateTime
        || value instanceof OffsetDateTime
        || value instanceof Duration
        || value instanceof DurationValue
        || value instanceof Point
        || value instanceof VectorValue) {
      return value;
    }
    if (value instanceof ZonedDateTime zonedDateTime) {
      return toSupportedZone(zonedDateTime);
    }
    if (value instanceof BigInteger bigInteger) {
      return bigInteger.bitLength() < Long.SIZE ? bigInteger.longValue() : bigInteger.toString();
    }
    if (value instanceof BigDecimal bigDecimal) {
      return bigDecimal.doubleValue();
    }
    if (value instanceof Number number) {
      return number.doubleValue();
    }
    if (value instanceof byte[] bytes) {
      return Base64.getEncoder().encodeToString(bytes);
    }
    if (value instanceof Timestamp timestamp) {
      return timestamp.toLocalDateTime();
    }
    if (value instanceof java.sql.Date sqlDate) {
      return sqlDate.toLocalDate();
    }
    if (value instanceof Date date) {
      return toSupportedZone(ZonedDateTime.ofInstant(date.toInstant(), ZoneId.systemDefault()));
    }
    if (value instanceof Instant instant) {
      return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
    if (value instanceof Character || value instanceof Enum<?>) {
      return value.toString();
    }
    if (value instanceof Map<?, ?> map) {
      Map<String, Object> converted = new LinkedHashMap<>();
      map.forEach((key, element) -> converted.put(String.valueOf(key), toParameter(element)));
      return converted;
    }
    if (value instanceof Collection<?> collection) {
      List<Object> converted = new ArrayList<>(collection.size());
      collection.forEach(element -> converted.add(toParameter(element)));
      return converted;
    }
    if (value.getClass().isArray()) {
      int length = Array.getLength(value);
      List<Object> converted = new ArrayList<>(length);
      for (int i = 0; i < length; i++) {
        converted.add(toParameter(Array.get(value, i)));
      }
      return converted;
    }
    return value.toString();
  }

  /**
   * A date and time in a time zone Relate knows. Relate takes region ids like Europe/Brussels and
   * offsets, not the ids without a region like UTC, GMT or CET: a date and time in one of those is
   * passed with its offset instead, which keeps the instant.
   */
  static Object toSupportedZone(ZonedDateTime zonedDateTime) {
    ZoneId zone = zonedDateTime.getZone();
    if (zone instanceof ZoneOffset || zone.getId().contains("/")) {
      return zonedDateTime;
    }
    return zonedDateTime.toOffsetDateTime();
  }

  /** A result row: the column names with the converted values. */
  public static Map<String, Object> toRow(List<String> columns, List<Object> values) {
    Map<String, Object> row = new LinkedHashMap<>();
    for (int i = 0; i < columns.size(); i++) {
      row.put(columns.get(i), i < values.size() ? toValue(values.get(i)) : null);
    }
    return row;
  }

  /**
   * A result value as the graph connections return it: nodes, relationships and paths as graph
   * values, vectors as lists of numbers, durations as ISO-8601 text and points as Cypher point
   * literals. Other values are plain Java values already.
   */
  public static Object toValue(Object value) {
    if (value instanceof Node node) {
      return toNode(node);
    }
    if (value instanceof Relationship relationship) {
      return toRelationship(relationship);
    }
    if (value instanceof Path path) {
      return toPath(path);
    }
    if (value instanceof VectorValue vector) {
      return new ArrayList<>(vector.coordinates());
    }
    if (value instanceof DurationValue duration) {
      return toIsoDuration(duration);
    }
    if (value instanceof Point point) {
      return toPointLiteral(point);
    }
    if (value instanceof Map<?, ?> map) {
      Map<String, Object> converted = new LinkedHashMap<>();
      map.forEach((key, element) -> converted.put(String.valueOf(key), toValue(element)));
      return converted;
    }
    if (value instanceof List<?> list) {
      List<Object> converted = new ArrayList<>(list.size());
      list.forEach(element -> converted.add(toValue(element)));
      return converted;
    }
    return value;
  }

  static GraphNodeValue toNode(Node node) {
    return new GraphNodeValue(
        node.elementId(), new ArrayList<>(node.labels()), toProperties(node.properties()));
  }

  static GraphRelationshipValue toRelationship(Relationship relationship) {
    return new GraphRelationshipValue(
        relationship.elementId(),
        relationship.type(),
        relationship.startElementId(),
        relationship.endElementId(),
        toProperties(relationship.properties()));
  }

  /** A path alternates nodes and relationships: node, relationship, node, ... */
  static GraphPathValue toPath(Path path) {
    List<GraphNodeValue> nodes = new ArrayList<>();
    List<GraphRelationshipValue> relationships = new ArrayList<>();
    for (Object element : path.elements()) {
      if (element instanceof Node node) {
        nodes.add(toNode(node));
      } else if (element instanceof Relationship relationship) {
        relationships.add(toRelationship(relationship));
      }
    }
    return new GraphPathValue(nodes, relationships);
  }

  private static Map<String, Object> toProperties(Map<String, Object> properties) {
    Map<String, Object> converted = new LinkedHashMap<>();
    if (properties != null) {
      properties.forEach((key, element) -> converted.put(key, toValue(element)));
    }
    return converted;
  }

  /** A duration in the ISO-8601 form Cypher's duration() reads, for example P1M2DT3.5S. */
  static String toIsoDuration(DurationValue duration) {
    StringBuilder iso = new StringBuilder("P");
    iso.append(duration.months()).append('M').append(duration.days()).append("DT");
    BigDecimal seconds =
        BigDecimal.valueOf(duration.seconds())
            .add(BigDecimal.valueOf(duration.nanos(), 9))
            .stripTrailingZeros();
    iso.append(seconds.scale() < 0 ? seconds.setScale(0) : seconds).append('S');
    return iso.toString();
  }

  /**
   * A point as the Cypher literal which creates it, for example point({srid: 7203, x: 1.0, ...})
   */
  static String toPointLiteral(Point point) {
    StringBuilder literal = new StringBuilder("point({srid: ");
    literal
        .append(point.srid())
        .append(", x: ")
        .append(point.x())
        .append(", y: ")
        .append(point.y());
    if (point.z() != null) {
      literal.append(", z: ").append(point.z());
    }
    return literal.append("})").toString();
  }
}
