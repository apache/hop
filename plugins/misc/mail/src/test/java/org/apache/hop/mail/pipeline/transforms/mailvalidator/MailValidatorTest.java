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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.mail.common.validation.MailValidationLevel;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MailValidatorTest {

  private TransformMockHelper<MailValidatorMeta, MailValidatorData> mockHelper;
  private MailValidatorMeta meta;
  private MailValidatorData data;
  private final List<Object[]> output = new ArrayList<>();
  private IRowMeta outputRowMeta;

  @BeforeEach
  void setUp() {
    mockHelper =
        new TransformMockHelper<>(
            "Mail validator", MailValidatorMeta.class, MailValidatorData.class);
    when(mockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(mockHelper.iLogChannel);
    when(mockHelper.pipeline.isRunning()).thenReturn(true);

    meta = new MailValidatorMeta();
    meta.setDefault();
    meta.setEmailField("email");
    data = new MailValidatorData();
  }

  @AfterEach
  void tearDown() {
    mockHelper.cleanUp();
  }

  private List<Object[]> run(Object[]... rows) throws Exception {
    MailValidator transform =
        spy(
            new MailValidator(
                mockHelper.transformMeta,
                meta,
                data,
                0,
                mockHelper.pipelineMeta,
                mockHelper.pipeline));
    IRowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("email"));
    inputRowMeta.addValueMeta(new ValueMetaString("server"));
    doReturn(inputRowMeta).when(transform).getInputRowMeta();

    // The rows, then null for the end of the input.
    Object[] next = Arrays.copyOfRange(rows, 1, rows.length + 1, Object[].class);
    doReturn(rows[0], next).when(transform).getRow();
    doAnswer(
            invocation -> {
              outputRowMeta = invocation.getArgument(0);
              output.add(invocation.getArgument(1));
              return null;
            })
        .when(transform)
        .putRow(any(), any());

    assertTrue(transform.init());
    try {
      while (transform.processRow()) {
        // next row
      }
    } finally {
      transform.dispose();
    }
    return output;
  }

  @Test
  void writesResultErrorAndStatus() throws Exception {
    meta.setValidationLevel(MailValidationLevel.SYNTAX);

    run(new Object[] {"user@example.com", null}, new Object[] {"not an address", null});

    assertEquals(2, output.size());
    assertEquals(5, outputRowMeta.size());
    assertEquals(Boolean.TRUE, output.get(0)[2]);
    assertNull(output.get(0)[3]);
    assertEquals("VALID", output.get(0)[4]);
    assertEquals(Boolean.FALSE, output.get(1)[2]);
    assertTrue(((String) output.get(1)[3]).contains("not an address"));
    assertEquals("INVALID", output.get(1)[4]);
  }

  @Test
  void writesTheMessagesWhenTheResultIsAString() throws Exception {
    meta.setValidationLevel(MailValidationLevel.SYNTAX);
    meta.setResultAsString(true);
    meta.setErrorsFieldName("");
    meta.setStatusFieldName("");

    run(new Object[] {"user@example.com", null}, new Object[] {"", null});

    assertEquals(3, outputRowMeta.size());
    assertEquals("email address is valid", output.get(0)[2]);
    assertEquals("email address is not valid", output.get(1)[2]);
  }

  @Test
  void unknownCountsAsNotValidUnlessConfigured() throws Exception {
    String closedServer = "127.0.0.1:" + freePort();
    meta.setValidationLevel(MailValidationLevel.MAILBOX);
    meta.setSmtpServer(closedServer);
    meta.setTimeout("2000");

    run(new Object[] {"user@example.com", null});
    assertEquals(Boolean.FALSE, output.get(0)[2]);
    assertEquals("UNKNOWN", output.get(0)[4]);

    output.clear();
    data = new MailValidatorData();
    meta.setUnknownIsValid(true);
    run(new Object[] {"user@example.com", null});
    assertEquals(Boolean.TRUE, output.get(0)[2]);
    assertEquals("UNKNOWN", output.get(0)[4]);
  }

  @Test
  void takesTheMailServerFromAField() throws Exception {
    meta.setValidationLevel(MailValidationLevel.MAILBOX);
    meta.setSmtpServerFromField(true);
    meta.setSmtpServerField("server");
    meta.setTimeout("2000");

    run(new Object[] {"user@example.com", "127.0.0.1:" + freePort()});
    // The server from the row was asked (and refused the connection): no DNS answer is involved.
    assertEquals("UNKNOWN", output.get(0)[4]);
    assertTrue(((String) output.get(0)[3]).contains("127.0.0.1"), (String) output.get(0)[3]);
  }

  @Test
  void oldTransformsNamedTheServerFieldInTheServerSetting() throws Exception {
    // The Kettle step looked the field up by the name in the server setting.
    meta.setValidationLevel(MailValidationLevel.MAILBOX);
    meta.setSmtpServerFromField(true);
    meta.setSmtpServer("server");
    meta.setSmtpServerField(null);
    meta.setTimeout("2000");

    run(new Object[] {"user@example.com", "127.0.0.1:" + freePort()});
    assertTrue(((String) output.get(0)[3]).contains("127.0.0.1"), (String) output.get(0)[3]);
  }

  @Test
  void missingEmailFieldStopsTheTransform() {
    meta.setValidationLevel(MailValidationLevel.SYNTAX);
    meta.setEmailField("no_such_field");
    assertThrows(HopException.class, () -> run(new Object[] {"user@example.com", null}));
  }

  @Test
  void initFailsWithoutAResultField() {
    meta.setResultFieldName("");
    MailValidator transform =
        new MailValidator(
            mockHelper.transformMeta, meta, data, 0, mockHelper.pipelineMeta, mockHelper.pipeline);
    assertFalse(transform.init());
  }

  /** A port on 127.0.0.1 that nothing listens on, so connections are refused at once. */
  private static int freePort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
      return socket.getLocalPort();
    }
  }
}
