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

package org.apache.hop.beam.pipeline.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

class BeamKeyedTransformsTest {

  private static Node transform(String xml) throws Exception {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlString("<transform>" + xml + "</transform>"), TransformMeta.XML_TAG);
  }

  private static IRowMeta rowMeta(String... names) {
    RowMeta rowMeta = new RowMeta();
    for (String name : names) {
      rowMeta.addValueMeta(new ValueMetaString(name));
    }
    return rowMeta;
  }

  @Test
  void groupByGroupsOnItsGroupFields() throws Exception {
    BeamKeyedTransforms.Key key =
        BeamKeyedTransforms.key(
            "GroupBy",
            transform("<group><field><name>a</name></field><field><name>b</name></field></group>"),
            rowMeta("a", "b", "c"));

    assertEquals(List.of("a", "b"), key.fields());
    assertEquals(List.of(), key.caseInsensitiveFields());
  }

  @Test
  void groupByWithoutGroupFieldsIsNotKeyed() throws Exception {
    assertNull(BeamKeyedTransforms.key("GroupBy", transform("<group/>"), rowMeta("a")));
  }

  @Test
  void uniqueRowsGroupsOnItsCompareFieldsWithTheirCase() throws Exception {
    BeamKeyedTransforms.Key key =
        BeamKeyedTransforms.key(
            "Unique",
            transform(
                "<fields><field><name>a</name><case_insensitive>Y</case_insensitive></field>"
                    + "<field><name>b</name><case_insensitive>N</case_insensitive></field>"
                    + "</fields>"),
            rowMeta("a", "b", "c"));

    assertEquals(List.of("a", "b"), key.fields());
    assertEquals(List.of("a"), key.caseInsensitiveFields());
  }

  @Test
  void uniqueRowsWithoutCompareFieldsGroupsOnEveryField() throws Exception {
    BeamKeyedTransforms.Key key =
        BeamKeyedTransforms.key("Unique", transform("<fields/>"), rowMeta("a", "b"));

    assertEquals(List.of("a", "b"), key.fields());
  }

  @Test
  void denormaliserGroupsOnItsGroupFields() throws Exception {
    BeamKeyedTransforms.Key key =
        BeamKeyedTransforms.key(
            "Denormaliser",
            transform(
                "<key_field>k</key_field><group><field><name>id</name></field></group>"
                    + "<fields><field><field_name>v</field_name></field></fields>"),
            rowMeta("id", "k", "v"));

    assertEquals(List.of("id"), key.fields());
  }

  @Test
  void denormaliserWithoutGroupFieldsPutsEveryRowInOneGroup() throws Exception {
    BeamKeyedTransforms.Key key =
        BeamKeyedTransforms.key("Denormaliser", transform("<group/>"), rowMeta("k", "v"));

    assertEquals(List.of(), key.fields());
  }

  @Test
  void otherTransformsAreNotKeyed() throws Exception {
    assertNull(BeamKeyedTransforms.key("Dummy", transform(""), rowMeta("a")));
  }

  @Test
  void enhancedJsonOutputGroupsOnItsKeyFields() throws Exception {
    BeamKeyedTransforms.Key key =
        BeamKeyedTransforms.key(
            "EnhancedJsonOutput",
            transform(
                "<key_fields><key_field><key_field_name>id</key_field_name></key_field>"
                    + "</key_fields><fields><field><name>v</name></field></fields>"),
            rowMeta("id", "v"));

    assertEquals(List.of("id"), key.fields());
    assertNull(
        BeamKeyedTransforms.key("EnhancedJsonOutput", transform("<key_fields/>"), rowMeta("v")));
  }
}
