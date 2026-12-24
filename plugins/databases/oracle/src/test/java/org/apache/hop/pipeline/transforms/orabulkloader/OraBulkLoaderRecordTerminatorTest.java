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

package org.apache.hop.pipeline.transforms.orabulkloader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The alternative record terminator goes into the control file as the hex of its bytes in the data
 * file's encoding, two digits a byte (#10232).
 */
class OraBulkLoaderRecordTerminatorTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private TransformMockHelper<OraBulkLoaderMeta, OraBulkLoaderData> helper;
  private OraBulkLoader loader;

  @BeforeAll
  static void setUpBeforeClass() throws HopException {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>(
            "Oracle bulk loader", OraBulkLoaderMeta.class, OraBulkLoaderData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    loader =
        new OraBulkLoader(
            helper.transformMeta,
            new OraBulkLoaderMeta(),
            new OraBulkLoaderData(),
            0,
            helper.pipelineMeta,
            helper.pipeline);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  @Test
  void asciiTerminator() throws Exception {
    assertEquals("7c454f527c0a", loader.encodeRecordTerminator("|EOR|\\n", "UTF-8"));
  }

  @Test
  void nonAsciiTerminatorInUtf8() throws Exception {
    // ¶ is c2 b6 in UTF-8; signed, those bytes came out as ffffffc2ffffffb6
    assertEquals("c2b6c2b60a", loader.encodeRecordTerminator("¶¶\\n", "UTF-8"));
    assertEquals("e282ac", loader.encodeRecordTerminator("€", "UTF-8"));
  }

  @Test
  void nonAsciiTerminatorInASingleByteEncoding() throws Exception {
    assertEquals("b60a", loader.encodeRecordTerminator("¶\\n", "ISO-8859-1"));
  }
}
