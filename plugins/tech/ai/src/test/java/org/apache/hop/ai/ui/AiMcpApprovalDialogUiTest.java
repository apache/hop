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

package org.apache.hop.ai.ui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The question before an MCP server starts or a tool that may change things runs. */
@Tag("uitest")
class AiMcpApprovalDialogUiTest extends SwtBotTestBase {

  private static final Class<?> PKG = AiMcpApprovalDialog.class;
  private static final String TITLE = "Allow this tool call?";
  private static final String DETAILS =
      "{\n  \"sql\" : \"" + "x".repeat(400) + " DROP TABLE orders\"\n}";

  @BeforeAll
  static void init() throws Exception {
    HopGuiEnvironment.init();
  }

  @Test
  void theDetailsAreShownInFullAndAllowAllows() {
    AtomicBoolean allowed = new AtomicBoolean();
    withDialog(
        shell -> allowed.set(AiMcpApprovalDialog.open(shell, TITLE, "Message", DETAILS)),
        bot -> {
          SWTBot dialog = bot.shell(TITLE).activate().bot();
          assertEquals(DETAILS, dialog.text(0).getText().replace("\r\n", "\n"));
          dialog.button(BaseMessages.getString(PKG, "AiMcpApprovalDialog.Allow")).click();
        });
    assertTrue(allowed.get());
  }

  @Test
  void argumentsAreIndented() {
    assertEquals(
        "{\n  \"a\" : 1\n}",
        AiMcpApprovalDialog.formatArguments("{\"a\":1}").replace("\r\n", "\n"));
    assertEquals("not json", AiMcpApprovalDialog.formatArguments("not json"));
    assertEquals("{}", AiMcpApprovalDialog.formatArguments(" "));
  }
}
