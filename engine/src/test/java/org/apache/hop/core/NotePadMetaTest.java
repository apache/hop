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
 *
 */

package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

class NotePadMetaTest {

  @Test
  void testSerialization() throws Exception {

    NotePadMeta note = new NotePadMeta();
    note.setNote("This is a test");
    note.setWidth(1000);
    note.setHeight(500);
    note.setLocation(123, 456);
    note.setFontName("Arial");
    note.setFontSize(20);
    note.setFontBold(true);
    note.setFontItalic(true);
    note.setFontColorRed(100);
    note.setFontColorGreen(150);
    note.setFontColorBlue(200);
    note.setBackGroundColorRed(20);
    note.setBackGroundColorGreen(30);
    note.setBackGroundColorBlue(40);
    note.setBorderColorRed(250);
    note.setBorderColorGreen(251);
    note.setBorderColorBlue(252);
    note.setMarkdown(true);
    note.setNoteType(NotePadType.WARNING);

    String xml = note.getXml();

    Node notepadNode = XmlHandler.getSubNode(XmlHandler.loadXmlString(xml), NotePadMeta.XML_TAG);
    NotePadMeta copy = XmlMetadataUtil.deSerializeFromXml(notepadNode, NotePadMeta.class, null);

    assertEquals(xml, copy.getXml());
    assertTrue(copy.isMarkdown());
    assertEquals(NotePadType.WARNING, copy.getNoteType());
  }

  @Test
  void aCopyKeepsTheMinimumSizeOfItsText() {
    NotePadMeta note = new NotePadMeta("Some text", 10, 20, 100, 50);
    note.setMinimumWidth(80);
    note.setMinimumHeight(30);

    NotePadMeta copy = new NotePadMeta(note);

    assertEquals(80, copy.getMinimumWidth());
    assertEquals(30, copy.getMinimumHeight());
  }
}
