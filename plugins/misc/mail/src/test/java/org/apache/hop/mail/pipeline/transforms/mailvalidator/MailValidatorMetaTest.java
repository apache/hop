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

package org.apache.hop.mail.pipeline.transforms.mailvalidator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.mail.common.validation.MailValidationLevel;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

class MailValidatorMetaTest {

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopClientEnvironment.init();
  }

  private static MailValidatorMeta load(String xml) throws Exception {
    Node node = XmlHandler.getSubNode(XmlHandler.loadXmlString(xml), TransformMeta.XML_TAG);
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.loadXml(node, new MemoryMetadataProvider());
    return meta;
  }

  private static MailValidatorMeta loadResource(String resource) throws Exception {
    Node node =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlFile(MailValidatorMetaTest.class.getResourceAsStream(resource)),
            TransformMeta.XML_TAG);
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.loadXml(node, new MemoryMetadataProvider());
    return meta;
  }

  private static String wrap(String xml) {
    return XmlHandler.openTag(TransformMeta.XML_TAG)
        + xml
        + XmlHandler.closeTag(TransformMeta.XML_TAG);
  }

  @Test
  void readsTransformsOfTheExternalPlugin() throws Exception {
    MailValidatorMeta meta = loadResource("/mailvalidator-transform-legacy.xml");

    assertEquals("email", meta.getEmailField());
    assertEquals("is_valid", meta.getResultFieldName());
    assertTrue(meta.isResultAsString());
    assertEquals("valid", meta.getEmailValidMessage());
    assertEquals("not valid", meta.getEmailNotValidMessage());
    assertEquals("why", meta.getErrorsFieldName());
    assertEquals("5000", meta.getTimeout());
    assertEquals("mail.internal.corp", meta.getSmtpServer());
    assertEquals("check@example.com", meta.getEmailSender());
    assertEquals("smtp_server", meta.getSmtpServerField());
    assertTrue(meta.isSmtpServerFromField());
    // The SMTP check of the old transform is the mailbox level.
    assertEquals(MailValidationLevel.MAILBOX, meta.getValidationLevel());
    assertFalse(meta.isUnknownIsValid());
  }

  @Test
  void oldTransformWithoutSmtpCheckChecksTheSyntaxOnly() throws Exception {
    MailValidatorMeta meta = load(wrap("<emailfield>email</emailfield><smtpCheck>N</smtpCheck>"));
    assertEquals(MailValidationLevel.SYNTAX, meta.getValidationLevel());
    assertFalse(meta.isSmtpCheck());
  }

  @Test
  void levelWithoutLoadXmlFollowsTheSmtpCheck() {
    MailValidatorMeta meta = new MailValidatorMeta();
    assertEquals(MailValidationLevel.SYNTAX, meta.getEffectiveValidationLevel());
    meta.setSmtpCheck(true);
    assertEquals(MailValidationLevel.MAILBOX, meta.getEffectiveValidationLevel());
  }

  @Test
  void newTransformsCheckTheDomain() {
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.setDefault();
    assertEquals(MailValidationLevel.DOMAIN, meta.getValidationLevel());
    assertFalse(meta.isSmtpCheck());
  }

  @Test
  void writesTheLevelAndTheOldSwitch() throws Exception {
    MailValidatorMeta meta = loadResource("/mailvalidator-transform-legacy.xml");
    meta.setValidationLevel(MailValidationLevel.DOMAIN);
    meta.setStatusFieldName("status");
    meta.setHeloName("client.example.com");
    meta.setUnknownIsValid(true);

    String xml = meta.getXml();
    assertTrue(xml.contains("<validation_level>DOMAIN</validation_level>"), xml);
    // Older versions only know the switch: DOMAIN is not a mailbox check there.
    assertTrue(xml.contains("<smtpCheck>N</smtpCheck>"), xml);

    MailValidatorMeta copy = load(wrap(xml));
    assertEquals(MailValidationLevel.DOMAIN, copy.getValidationLevel());
    assertEquals("status", copy.getStatusFieldName());
    assertEquals("client.example.com", copy.getHeloName());
    assertTrue(copy.isUnknownIsValid());
    assertEquals(xml, copy.getXml());

    meta.setValidationLevel(MailValidationLevel.MAILBOX);
    assertTrue(meta.getXml().contains("<smtpCheck>Y</smtpCheck>"));
  }

  @Test
  void addsResultErrorAndStatusFields() throws Exception {
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.setDefault();
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("email"));
    meta.getFields(rowMeta, "validator", null, null, new Variables(), null);

    assertEquals(4, rowMeta.size());
    assertEquals("result", rowMeta.getValueMeta(1).getName());
    assertEquals(IValueMeta.TYPE_BOOLEAN, rowMeta.getValueMeta(1).getType());
    assertEquals("error_message", rowMeta.getValueMeta(2).getName());
    assertEquals("status", rowMeta.getValueMeta(3).getName());

    meta.setResultAsString(true);
    meta.setErrorsFieldName("");
    meta.setStatusFieldName(null);
    rowMeta = new RowMeta();
    meta.getFields(rowMeta, "validator", null, null, new Variables(), null);
    assertEquals(1, rowMeta.size());
    assertEquals(IValueMeta.TYPE_STRING, rowMeta.getValueMeta(0).getType());
  }
}
