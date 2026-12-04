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

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.graph.CypherGraphDialect;
import org.apache.hop.core.graph.CypherStatements;
import org.apache.hop.core.graph.GraphIndex;

/**
 * Relate speaks Cypher 25 with the index, constraint and vector index syntax of Neo4j 5, and has
 * Neo4j's vector index procedures with the same scores. Like Neo4j, it only runs CALL { ... } IN
 * TRANSACTIONS in an implicit transaction.
 */
public class RelateGraphDialect extends CypherGraphDialect {

  public static final RelateGraphDialect INSTANCE = new RelateGraphDialect();

  public RelateGraphDialect() {
    super("RELATE");
  }

  @Override
  public boolean isRequiringAutoCommit(String statement) {
    return CypherStatements.isCommittingItself(statement);
  }

  /**
   * The indexes from the rows of SHOW INDEXES. Lookup indexes on all labels or types are left out.
   * Unique indexes are those backing a uniqueness or key constraint.
   */
  static List<GraphIndex> toIndexes(List<Map<String, Object>> rows) {
    List<GraphIndex> indexes = new ArrayList<>();
    for (Map<String, Object> row : rows) {
      List<String> labels = toStrings(row.get("labelsOrTypes"));
      List<String> properties = toStrings(row.get("properties"));
      if (labels.isEmpty() || properties.isEmpty()) {
        continue;
      }
      String type = String.valueOf(row.get("type")).toUpperCase(Locale.ROOT);
      boolean unique = row.get("owningConstraint") != null || type.contains("UNIQUE");
      boolean relationship = "RELATIONSHIP".equalsIgnoreCase(String.valueOf(row.get("entityType")));
      Object name = row.get("name");
      indexes.add(
          new GraphIndex(
              name == null ? "" : name.toString(), relationship, labels, properties, unique));
    }
    return indexes;
  }

  private static List<String> toStrings(Object value) {
    List<String> strings = new ArrayList<>();
    if (value instanceof Iterable<?> iterable) {
      for (Object element : iterable) {
        if (element != null && StringUtils.isNotEmpty(element.toString())) {
          strings.add(element.toString());
        }
      }
    } else if (value != null && StringUtils.isNotEmpty(value.toString())) {
      strings.add(value.toString());
    }
    return strings;
  }
}
