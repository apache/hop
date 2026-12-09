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

package org.apache.hop.pipeline.transforms.tika;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Parses a small HTML document with every output format the Tika transform offers.
 *
 * <p>Saxon is on the test class path, as it is in lib/core of a Hop installation: the Xml and HTML
 * formats must not depend on the XSLT provider that the class path happens to offer.
 */
class TikaOutputTest {

  private static final String DOCUMENT =
      "<html><head><title>Tika test page</title>"
          + "<meta name=\"author\" content=\"Hop\"></head>"
          + "<body><h1>Heading</h1><p>First paragraph &amp; more.</p></body></html>";

  private TikaOutput tikaOutput;

  @BeforeEach
  void setUp() {
    tikaOutput =
        new TikaOutput(
            getClass().getClassLoader(), new LogChannel("TikaOutputTest"), new Variables());
  }

  private String parse(String format) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    tikaOutput.parse(
        new ByteArrayInputStream(DOCUMENT.getBytes(StandardCharsets.UTF_8)), format, out);
    return out.toString(StandardCharsets.UTF_8);
  }

  @Test
  void plainText() throws Exception {
    String text = parse("Plain text");
    assertTrue(text.contains("Heading"), text);
    assertTrue(text.contains("First paragraph & more."), text);
    assertFalse(text.contains("<p>"), text);
  }

  @Test
  void mainContent() throws Exception {
    String text = parse("Main content");
    assertTrue(text.contains("First paragraph & more."), text);
    assertFalse(text.contains("<p>"), text);
  }

  @Test
  void xml() throws Exception {
    String xml = parse("Xml");
    assertTrue(xml.contains("<html xmlns=\"http://www.w3.org/1999/xhtml\">"), xml);
    assertTrue(xml.contains("<title>Tika test page</title>"), xml);
    assertTrue(xml.contains("<h1>Heading</h1>"), xml);
    assertTrue(xml.contains("<p>First paragraph &amp; more.</p>"), xml);
  }

  @Test
  void html() throws Exception {
    String html = parse("HTML");
    assertTrue(html.contains("<title>Tika test page</title>"), html);
    assertTrue(html.contains("<h1>Heading</h1>"), html);
    assertTrue(html.contains("<p>First paragraph &amp; more.</p>"), html);
    assertFalse(html.startsWith("<?xml"), html);
  }

  @Test
  void json() throws Exception {
    String json = parse("JSON");
    assertTrue(json.startsWith("{ "), json);
    assertTrue(json.contains("\"dc:title\":\"Tika test page\""), json);
    assertEquals("Tika test page", tikaOutput.getLastMetadata().get("dc:title"));
  }
}
