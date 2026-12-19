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

package org.apache.hop.workflow.actions.http;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.encryption.HopTwoWayPasswordEncoder;
import org.apache.hop.core.encryption.TwoWayPasswordEncoderPlugin;
import org.apache.hop.core.encryption.TwoWayPasswordEncoderPluginType;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

/** The target file extension that older versions wrote as {@code targetfilename_extention}. */
class ActionHttpLegacyXmlTest {

  @BeforeEach
  void beforeEach() throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        HopTwoWayPasswordEncoder.class.getName(),
        TwoWayPasswordEncoderPluginType.class,
        TwoWayPasswordEncoderPlugin.class);
    Encr.init("Hop");
    registry.registerPluginClass(ActionHttp.class.getName(), ActionPluginType.class, Action.class);
  }

  @Test
  void legacyExtensionIsReadWhenAWorkflowIsOpened() throws Exception {
    // Opening a workflow reads the annotated fields and doesn't call the action's loadXml
    ActionHttp action = openInWorkflow("<targetfilename_extention>txt</targetfilename_extention>");
    assertEquals("txt", action.getTargetFilenameExtension());
  }

  @Test
  void legacyExtensionIsReadWhenAnActionIsPasted() throws Exception {
    ActionHttp action = paste("<targetfilename_extention>txt</targetfilename_extention>");
    assertEquals("txt", action.getTargetFilenameExtension());
  }

  @Test
  void theCurrentTagWinsOverTheLegacyOne() throws Exception {
    ActionHttp action =
        openInWorkflow(
            "<targetfilename_extension>csv</targetfilename_extension>"
                + "<targetfilename_extention>txt</targetfilename_extention>");
    assertEquals("csv", action.getTargetFilenameExtension());
    assertEquals(
        "csv",
        openInWorkflow("<targetfilename_extension>csv</targetfilename_extension>")
            .getTargetFilenameExtension());
  }

  private static String actionXml(String settings) {
    return "<action><name>get</name><type>HTTP</type><url>http://localhost/get</url>"
        + "<targetfilename>/tmp/result</targetfilename><date_time_added>Y</date_time_added>"
        + settings
        + "<parallel>N</parallel><xloc>10</xloc><yloc>10</yloc></action>";
  }

  private static ActionHttp openInWorkflow(String settings) throws Exception {
    String xml =
        "<workflow><name>legacy</name><actions>" + actionXml(settings) + "</actions></workflow>";
    WorkflowMeta workflowMeta =
        new WorkflowMeta(
            new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)),
            new MemoryMetadataProvider(),
            new Variables());
    return (ActionHttp) workflowMeta.findAction("get").getAction();
  }

  private static ActionHttp paste(String settings) throws Exception {
    Node node = XmlHandler.getSubNode(XmlHandler.loadXmlString(actionXml(settings)), "action");
    return (ActionHttp)
        new ActionMeta(node, new MemoryMetadataProvider(), new Variables()).getAction();
  }
}
