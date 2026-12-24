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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.databases.oracle.OracleConnectionType;
import org.apache.hop.databases.oracle.OracleDatabaseMeta;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.w3c.dom.Node;

/**
 * The connect identifier after the {@code @} of sqlldr's {@code userid}, for the URLs each Oracle
 * connection type builds. sqlldr cannot read the thin driver's {@code host:port:SID}, so a SID
 * connection gets a descriptor (#10231); every other form is passed as it was.
 */
class OraBulkLoaderConnectIdentifierTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private static final String SID_DESCRIPTOR =
      "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=dbhost)(PORT=1521))(CONNECT_DATA=(SID=ORCL)))";

  private TransformMockHelper<OraBulkLoaderMeta, OraBulkLoaderData> helper;
  private DatabaseMeta databaseMeta;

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
    databaseMeta = mock(DatabaseMeta.class);
    when(databaseMeta.getUsername()).thenReturn("scott");
    when(databaseMeta.getPassword()).thenReturn("tiger");
    when(helper.pipelineMeta.findDatabase(eq("ora"), any(IVariables.class)))
        .thenReturn(databaseMeta);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  @Test
  void sidConnectionGetsADescriptor() throws Exception {
    assertEquals(SID_DESCRIPTOR, connectIdentifier(OracleConnectionType.SID, "ORCL", false));
  }

  @Test
  void automaticSidFormsGetADescriptor() throws Exception {
    // Without a prefix AUTOMATIC has always read the database name as a SID, as ':' marks one.
    assertEquals(SID_DESCRIPTOR, connectIdentifier(OracleConnectionType.AUTOMATIC, "ORCL", false));
    assertEquals(SID_DESCRIPTOR, connectIdentifier(OracleConnectionType.AUTOMATIC, ":ORCL", false));
  }

  @Test
  void serviceNamesAreLeftAsTheyWere() throws Exception {
    assertEquals(
        "//dbhost:1521/FREEPDB1",
        connectIdentifier(OracleConnectionType.SERVICE_NAME, "FREEPDB1", false));
    assertEquals(
        "dbhost:1521/FREEPDB1",
        connectIdentifier(OracleConnectionType.AUTOMATIC, "/FREEPDB1", false));
  }

  @Test
  void aliasesAndDescriptorsAreLeftAsTheyWere() throws Exception {
    assertEquals("MYDB", connectIdentifier(OracleConnectionType.TNS_ALIAS, "MYDB", false));
    String descriptor =
        "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=h)(PORT=1))(CONNECT_DATA=(SERVICE_NAME=s)))";
    assertEquals(descriptor, connectIdentifier(OracleConnectionType.DESCRIPTOR, descriptor, false));
  }

  @Test
  void tcpsSidIsAlreadyADescriptor() throws Exception {
    assertEquals(
        "(description=(address=(protocol=tcps)(host=dbhost)(port=1521))(connect_data=(sid=ORCL)))",
        connectIdentifier(OracleConnectionType.SID, "ORCL", true));
  }

  @Test
  void onlyTheWholeSidFormIsRewritten() {
    assertEquals("host:port:ORCL", OraBulkLoader.sqlldrConnectIdentifier("host:port:ORCL"));
    assertEquals("a:1:b:c", OraBulkLoader.sqlldrConnectIdentifier("a:1:b:c"));
    assertEquals("", OraBulkLoader.sqlldrConnectIdentifier(""));
  }

  /** The URL a real Oracle connection builds, through the loader's command line. */
  private String connectIdentifier(OracleConnectionType type, String databaseName, boolean tcps)
      throws Exception {
    OracleDatabaseMeta oracle = new OracleDatabaseMeta();
    oracle.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    oracle.setConnectionType(type);
    oracle.setUseTcps(tcps);
    String url =
        type == OracleConnectionType.TNS_ALIAS || type == OracleConnectionType.DESCRIPTOR
            ? oracle.getURL("", "", databaseName)
            : oracle.getURL("dbhost", "1521", databaseName);
    when(databaseMeta.getURL(any(IVariables.class))).thenReturn(url);

    Matcher userid = Pattern.compile(" userid='scott/\\*{6}@([^']*+)'").matcher(commandLine());
    return userid.find() ? userid.group(1) : "<no userid in the command line>";
  }

  private String commandLine() throws Exception {
    String xml =
        "<transform>"
            + "<connection>ora</connection>"
            + "<sqlldr>/opt/oracle/bin/sqlldr</sqlldr>"
            + "<control_file>/tmp/ora/load.ctl</control_file>"
            + "<data_file>/tmp/ora/load.dat</data_file>"
            + "<load_method>AUTO_END</load_method>"
            + "</transform>";
    Node transformNode = XmlHandler.getSubNode(XmlHandler.loadXmlString(xml), "transform");
    OraBulkLoaderMeta meta = new OraBulkLoaderMeta();
    meta.loadXml(transformNode, new MemoryMetadataProvider());

    OraBulkLoader loader =
        new OraBulkLoader(
            helper.transformMeta,
            meta,
            new OraBulkLoaderData(),
            0,
            helper.pipelineMeta,
            helper.pipeline);
    return loader.createCommandLine(meta, false);
  }
}
