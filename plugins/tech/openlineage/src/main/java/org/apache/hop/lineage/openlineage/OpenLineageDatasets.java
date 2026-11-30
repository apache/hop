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

package org.apache.hop.lineage.openlineage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.openlineage.client.OpenLineageClientUtils;
import java.util.Iterator;
import java.util.Map;

/** Combines what several observations of one dataset say about it. */
final class OpenLineageDatasets {

  private static final ObjectMapper MAPPER = OpenLineageClientUtils.newObjectMapper();

  private OpenLineageDatasets() {}

  /**
   * One dataset with the facets of both descriptions: the later description replaces a facet it
   * has, such as the schema, and leaves the facets it does not have alone. A transform that reads a
   * file without knowing its columns does not erase the columns another one knew.
   *
   * @param type {@code InputDataset} or {@code OutputDataset}
   */
  static <T> T merge(T earlier, T later, Class<T> type) {
    if (earlier == null || earlier.equals(later)) {
      // The usual case: the same dataset observed again, such as a lookup per row
      return later;
    }
    ObjectNode merged = MAPPER.valueToTree(earlier);
    Iterator<Map.Entry<String, JsonNode>> fields = MAPPER.valueToTree(later).fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> field = fields.next();
      JsonNode value = field.getValue();
      if (value == null || value.isNull()) {
        continue;
      }
      // facets, inputFacets and outputFacets are merged by facet name
      if (value.isObject() && merged.get(field.getKey()) instanceof ObjectNode facets) {
        value
            .fields()
            .forEachRemaining(
                facet -> {
                  if (!facet.getValue().isNull()) {
                    facets.set(facet.getKey(), facet.getValue());
                  }
                });
      } else {
        merged.set(field.getKey(), value);
      }
    }
    return MAPPER.convertValue(merged, type);
  }
}
