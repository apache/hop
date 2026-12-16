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

package org.apache.hop.pipeline.transforms.propertyinput;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.junit.TrimWitness;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transforms.propertyinput.PropertyInputMeta.KeyValue;
import org.apache.hop.pipeline.transforms.propertyinput.PropertyInputMeta.PIField;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/** The trim type of a Property input field trims the characters Hop trims. Issue #2836. */
class PropertyInputTrimTest extends BasePropertyParsingTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private static final TrimWitness WITNESS = TrimWitness.ALL;

  @TempDir Path folder;

  @Test
  void trimsEachFieldByItsTrimType() throws Exception {
    // Escape every character, so the properties parser keeps the leading spaces of the value.
    StringBuilder escaped = new StringBuilder("k=");
    WITNESS.value().chars().forEach(c -> escaped.append(String.format("\\u%04X", c)));
    Path file = folder.resolve("witness.properties");
    Files.writeString(file, escaped + "\n", StandardCharsets.ISO_8859_1);

    PropertyInputMeta.PIFile piFile = new PropertyInputMeta.PIFile();
    piFile.setName(file.toString());
    meta.getFiles().add(piFile);
    transform = new PropertyInput(transformMeta, meta, data, 1, pipelineMeta, pipeline);
    transform.init();
    transform.addRowListener(rowListener);

    // A field without a trim type does not get here: getFields() fails on it.
    IValueMeta.TrimType[] trimTypes = {
      IValueMeta.TrimType.NONE,
      IValueMeta.TrimType.LEFT,
      IValueMeta.TrimType.RIGHT,
      IValueMeta.TrimType.BOTH
    };
    PIField[] fields = new PIField[trimTypes.length];
    for (int i = 0; i < trimTypes.length; i++) {
      fields[i] = new PIField("f" + i);
      fields[i].setColumn(KeyValue.VALUE);
      fields[i].setType("String");
      fields[i].setTrimType(trimTypes[i]);
    }
    setFields(fields);

    process();

    assertEquals(1, rows.size());
    Object[] row = rows.get(0);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_NONE), row[0]);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_LEFT), row[1]);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_RIGHT), row[2]);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_BOTH), row[3]);
  }
}
