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

import org.apache.hop.beam.pipeline.handler.BeamFieldFedReaders.Mode;
import org.apache.hop.core.xml.XmlHandler;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

class BeamFieldFedReadersTest {

  private static Node transform(String settings) throws Exception {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlString("<transform>" + settings + "</transform>"), "transform");
  }

  private static Mode mode(String pluginId, String settings) throws Exception {
    return BeamFieldFedReaders.mode(pluginId, transform(settings));
  }

  @Test
  void aReaderWithItsSourceInAFieldRunsPerBundle() throws Exception {
    assertEquals(Mode.PER_BUNDLE, mode("getXMLData", "<IsInFields>Y</IsInFields>"));
    assertEquals(Mode.PER_BUNDLE, mode("TextFileInput2", "<accept_filenames>Y</accept_filenames>"));
    assertEquals(Mode.PER_BUNDLE, mode("LDAPInput", "<dynamicfilter>Y</dynamicfilter>"));
    assertEquals(
        Mode.PER_BUNDLE,
        mode("ExecuteTests", "<test_name_input_field>test</test_name_input_field>"));
  }

  @Test
  void aReaderThatReadsItsOwnSourceRunsRowByRow() throws Exception {
    assertEquals(Mode.ROW_BY_ROW, mode("getXMLData", "<IsInFields>N</IsInFields>"));
    assertEquals(Mode.ROW_BY_ROW, mode("TextFileInput2", "<accept_filenames>N</accept_filenames>"));
    assertEquals(Mode.ROW_BY_ROW, mode("ExecuteTests", "<test_name_input_field/>"));
  }

  @Test
  void aReaderThatNumbersOrLimitsItsRowsRunsOnTheWholeStream() throws Exception {
    assertEquals(
        Mode.WHOLE_STREAM, mode("getXMLData", "<IsInFields>Y</IsInFields><rownum>Y</rownum>"));
    assertEquals(
        Mode.WHOLE_STREAM, mode("JsonInput", "<IsInFields>Y</IsInFields><limit>10</limit>"));
    assertEquals(
        Mode.WHOLE_STREAM,
        mode("JsonInput", "<IsInFields>Y</IsInFields><limit>${ROW_LIMIT}</limit>"));
    assertEquals(
        Mode.PER_BUNDLE,
        mode("JsonInput", "<IsInFields>Y</IsInFields><rownum>N</rownum><limit>0</limit>"));
    assertEquals(
        Mode.WHOLE_STREAM,
        mode("ExcelInput", "<accept_filenames>Y</accept_filenames><rownumfield>nr</rownumfield>"));
  }

  @Test
  void otherTransformsRunRowByRow() throws Exception {
    assertEquals(Mode.ROW_BY_ROW, mode("Dummy", "<IsInFields>Y</IsInFields>"));
  }

  /**
   * The transform it accepts file names from isn't there on a worker: the injector has the rows.
   */
  @Test
  void aReaderAcceptsItsFileNamesFromTheInjector() {
    assertEquals(
        "<accept_field>filename</accept_field>"
            + "<accept_transform_name>_INJECTOR_</accept_transform_name>",
        BeamFieldFedReaders.acceptFromInjector(
            "<accept_field>filename</accept_field>"
                + "<accept_transform_name>readback/*.csv</accept_transform_name>"));
    assertEquals(
        "<accept_transform_name/>",
        BeamFieldFedReaders.acceptFromInjector("<accept_transform_name/>"));
  }
}
