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
 *
 */
package org.apache.hop.pipeline.transforms.cassandraoutput;

import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

class CassandraOutputMetaTest {
  @Test
  void validateConvertToSecondsWithNONETTLUnits() {
    CassandraOutputMeta.TtlUnits ttlUnit = CassandraOutputMeta.TtlUnits.NONE;
    long value = 1;
    value = ttlUnit.convertToSeconds(value);

    Assertions.assertEquals(-1, value);
  }

  @Test
  void validateConvertToSecondsWithSecondsTTLUnits() {
    CassandraOutputMeta.TtlUnits ttlUnit = CassandraOutputMeta.TtlUnits.SECONDS;
    long value = 1;
    value = ttlUnit.convertToSeconds(value);

    Assertions.assertEquals(1, value);
  }

  @Test
  void validateConvertToSecondsWithMinutesTTLUnits() {
    CassandraOutputMeta.TtlUnits ttlUnit = CassandraOutputMeta.TtlUnits.MINUTES;
    long value = 1;
    value = ttlUnit.convertToSeconds(value);

    Assertions.assertEquals(60, value);
  }

  @Test
  void validateConvertToSecondsWithHOURSTTLUnits() {
    CassandraOutputMeta.TtlUnits ttlUnit = CassandraOutputMeta.TtlUnits.HOURS;
    long value = 1;
    value = ttlUnit.convertToSeconds(value);

    Assertions.assertEquals(3600, value);
  }

  @Test
  void validateConvertToSecondsWithDAYSTTLUnits() {
    CassandraOutputMeta.TtlUnits ttlUnit = CassandraOutputMeta.TtlUnits.DAYS;
    long value = 1;
    value = ttlUnit.convertToSeconds(value);

    Assertions.assertEquals(86400, value);
  }

  @Test
  void ttlUnitIsKeptInThePipelineFile() throws Exception {
    for (CassandraOutputMeta.TtlUnits unit : CassandraOutputMeta.TtlUnits.values()) {
      CassandraOutputMeta meta = new CassandraOutputMeta();
      meta.setTtlUnit(unit);
      Node node =
          XmlHandler.loadXmlString(
              XmlHandler.aroundTag("transform", meta.getXml()), "transform");

      CassandraOutputMeta read = new CassandraOutputMeta();
      read.loadXml(node, new MemoryMetadataProvider());

      Assertions.assertEquals(unit, read.getTtlUnit());
    }
  }
}
