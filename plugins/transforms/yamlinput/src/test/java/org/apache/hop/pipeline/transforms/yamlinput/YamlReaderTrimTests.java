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

package org.apache.hop.pipeline.transforms.yamlinput;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.TrimWitness;
import org.junit.jupiter.api.Test;

/** The trim type of a YAML input field trims the characters Hop trims. Issue #2836. */
class YamlReaderTrimTests {

  private static final TrimWitness WITNESS = TrimWitness.ALL;

  private static final int[] TRIM_TYPES = {
    IValueMeta.TRIM_TYPE_NONE,
    IValueMeta.TRIM_TYPE_LEFT,
    IValueMeta.TRIM_TYPE_RIGHT,
    IValueMeta.TRIM_TYPE_BOTH,
    -1,
    4
  };

  @Test
  void trimsEachFieldByItsTrimType() {
    // A double quoted scalar with every character escaped keeps the value as it is.
    StringBuilder escaped = new StringBuilder();
    WITNESS.value().chars().forEach(c -> escaped.append(String.format("\\u%04X", c)));
    YamlReader reader = new YamlReader();
    reader.loadString("v: \"" + escaped + "\"\n");

    RowMeta rowMeta = new RowMeta();
    String[] paths = new String[TRIM_TYPES.length];
    for (int i = 0; i < TRIM_TYPES.length; i++) {
      ValueMetaString valueMeta = new ValueMetaString("f" + i);
      valueMeta.setTrimType(TRIM_TYPES[i]);
      rowMeta.addValueMeta(valueMeta);
      paths[i] = "v";
    }
    reader.setFieldPaths(paths);

    Object[] row = reader.getRow(rowMeta);

    for (int i = 0; i < TRIM_TYPES.length; i++) {
      assertEquals(WITNESS.trimmed(TRIM_TYPES[i]), row[i], "trim type " + TRIM_TYPES[i]);
    }
  }
}
